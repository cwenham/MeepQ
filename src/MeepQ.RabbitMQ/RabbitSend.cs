using Meep2.SDK.Messages;
using Meep2.SDK.Modules;
using Meep2.SDK.Security;
using RabbitMQ.Client;
using RabbitMQ.Client.Exceptions;

namespace MeepQ.RabbitMQ;

/// <summary>
/// Publishes each message to a RabbitMQ exchange, or straight to a queue, with publisher confirms, so Meep's
/// <c>Confirm</c> below it passes a message on only once the broker has it. In Meeplang:
/// <c>Send "amqp://localhost" exchange="shipping" routing-key="{msg.region}" secret="rabbit"</c>, or
/// <c>Send "amqp://localhost" queue="invoices"</c>.
/// </summary>
/// <remarks>
/// <para>
/// Like every Send, it's a passthrough: messages go on downstream before they're published (Q157). Put a <c>Confirm</c>
/// under it to wait for the broker: the broker confirms a message once it has taken responsibility for it (written it
/// to disk, for a persistent message on a durable queue), and refuses one it can't route anywhere, since messages are
/// published as mandatory unless <c>mandatory=false</c>. Without a <c>Confirm</c>, a message the broker refuses becomes
/// an error, made from it, emitted when the broker says.
/// </para>
/// <para>
/// It publishes the message's body (a delivery from <c>Listen.RabbitMQ</c>, an HTTP request or response), or its JSON or
/// text, or <c>text=</c>; persistent unless <c>persistent=false</c>, with the message's ID as its message ID unless
/// <c>message-id=</c> says otherwise. Up to <c>max-unconfirmed=</c> (256) can wait for the broker at once; past that,
/// it waits for some to be confirmed before publishing more. When the pipeline finishes, it waits up to 10 seconds for
/// the rest.
/// </para>
/// </remarks>
[Verb("Send", Inflection = "RabbitMQ")]
[ChecksPermission(MeepPermissions.NetworkSend, "the broker's host and port")]
[ChecksPermission(MeepPermissions.SecretsRead, "the secret secret= names, holding the broker's password")]
[Role(VerbRole.Outlet)]
public sealed class RabbitSend(RabbitSendParameters parameters) : APassthrough<Message>, IChosenByParameters<RabbitSendParameters>, ISendsTo, IAsyncDisposable
{
    private static readonly TimeSpan s_drain = TimeSpan.FromSeconds(10);

    // The channel for each broker and login this Send publishes to; usually one.
    private readonly Dictionary<string, Publisher> _publishers = new(StringComparer.Ordinal);
    private readonly SemaphoreSlim _room = new(parameters.MaxUnconfirmed, parameters.MaxUnconfirmed);
    // Publishes the broker hasn't answered yet.
    private readonly System.Collections.Concurrent.ConcurrentDictionary<Task, byte> _pending = new();

    // Errors for refused publishes that couldn't go down the pipeline when the broker answered, as when it had
    // nothing else to do: the last flush emits them.
    private readonly System.Collections.Concurrent.ConcurrentQueue<ErrorMessage> _unsent = new();
    private ModuleContext? _context;

    private sealed record Publisher(RabbitConnections.Use Use, IChannel Channel);

    /// <inheritdoc/>
    public Computed<string> Address => parameters.Url;

    /// <summary>Takes amqp:// and amqps:// addresses, and an exchange or a queue but not both.</summary>
    public static string? WhyNot(RabbitSendParameters parameters, Message message)
    {
        ArgumentNullException.ThrowIfNull(parameters);
        if (!RabbitAddress.TryParse(parameters.Url.Evaluate(message), out var address, out var why))
            return why;
        if (parameters.Queue is not null && (parameters.Exchange is not null || parameters.RoutingKey is not null))
            return "takes queue= to publish straight to a queue, or exchange= and routing-key=, not both";
        return RabbitLogin.For(address!, parameters.User, parameters.Secret).WhyNot();
    }

    /// <inheritdoc/>
    protected override async ValueTask HandleAsync(Message message, ModuleContext context, CancellationToken cancellationToken)
    {
        if (message is ErrorMessage error)
        {
            context.LeftAlone(error);
            return;
        }

        RabbitAddress? address;
        string exchange, routingKey;
        BasicProperties properties;
        Payload payload;
        try
        {
            if (!RabbitAddress.TryParse(parameters.Url.Evaluate(message), out address, out var why))
            {
                context.EmitError($"Send.RabbitMQ {why}.");
                return;
            }
            exchange = parameters.Exchange?.Evaluate(message) ?? "";
            routingKey = parameters.Queue?.Evaluate(message) ?? parameters.RoutingKey?.Evaluate(message) ?? "";
            payload = await Payload.ForAsync(message, parameters.Text?.Evaluate(message), parameters.ContentType?.Evaluate(message), cancellationToken).ConfigureAwait(false);
            properties = Properties(message, payload);
        }
        catch (EvaluationException exception)
        {
            context.EmitError(exception.Message, exception);
            return;
        }
        catch (InvalidOperationException exception)
        {
            context.EmitError(exception.Message, exception);
            return;
        }
        context.DemandEndpoint(MeepPermissions.NetworkSend, message, address!.Host, address.Port, writtenInFull: parameters.Url.IsConstant);

        _context = context;
        var receipt = context.DeferReceipt();
        var outlet = receipt is null ? context.Outlet : null;
        Publisher publisher;
        try
        {
            publisher = await PublisherAsync(RabbitLogin.For(address, parameters.User, parameters.Secret), context, message, cancellationToken).ConfigureAwait(false);
            await _room.WaitAsync(cancellationToken).ConfigureAwait(false);
        }
        catch (Exception exception) when (Failure(exception))
        {
            context.EmitError($"Send.RabbitMQ couldn't publish to {address}: {exception.Message}", exception);
            return;
        }

        // Published now, confirmed later: the confirm settles the receipt a Confirm below waits for. The message is kept
        // until then, leases and all, so the pipeline doesn't finish, nor a delivery it came from close, before the
        // broker has answered.
        context.Keep(message);
        var publishing = PublishAsync(publisher.Channel, exchange, routingKey, parameters.Mandatory, properties, payload.Body);
        var answered = publishing.ContinueWith(
            done => Published(done, context, message, receipt, outlet, exchange, routingKey),
            CancellationToken.None, TaskContinuationOptions.ExecuteSynchronously, TaskScheduler.Default);
        _pending.TryAdd(answered, 0);
        _ = answered.ContinueWith(done => _pending.TryRemove(done, out _), TaskScheduler.Default);
    }

    /// <summary>
    /// When the pipeline has nothing else left to do, waits up to 10 seconds for the broker to answer what it hasn't,
    /// so an error for a message it refuses can still go down the pipeline. Not when the pipeline is stopping.
    /// </summary>
    protected override async ValueTask FlushAsync(ModuleContext context, CancellationToken cancellationToken)
    {
        if (context.Finishing && !context.Stopping.IsCancellationRequested)
            await DrainAsync(context.Time, cancellationToken).ConfigureAwait(false);
        while (_unsent.TryDequeue(out var error))
            context.Emit(error);
    }

    private async Task DrainAsync(TimeProvider time, CancellationToken cancellationToken)
    {
        if (_pending.IsEmpty)
            return;
        try
        {
            await Task.WhenAny(Task.WhenAll(_pending.Keys), Task.Delay(s_drain, time, cancellationToken)).ConfigureAwait(false);
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            // Stopping: what's left is left.
        }
    }

    private static async Task PublishAsync(IChannel channel, string exchange, string routingKey, bool mandatory, BasicProperties properties, ReadOnlyMemory<byte> body) =>
        await channel.BasicPublishAsync(exchange, routingKey, mandatory, properties, body, CancellationToken.None).ConfigureAwait(false);

    // The broker answered, or the channel went before it did.
    private void Published(Task done, ModuleContext context, Message message, SendReceipt? receipt, Outlet? outlet, string exchange, string routingKey)
    {
        _room.Release();
        try
        {
            Answered(done, message, receipt, outlet, exchange, routingKey);
        }
        finally
        {
            context.LetGo(message);
        }
    }

    private void Answered(Task done, Message message, SendReceipt? receipt, Outlet? outlet, string exchange, string routingKey)
    {
        if (done.IsCompletedSuccessfully)
        {
            receipt?.Confirm();
            return;
        }
        var why = Why(done.Exception?.GetBaseException(), exchange, routingKey);
        if (receipt is not null)
        {
            receipt.Fail(why);
            return;
        }
        // With no Confirm below, the error goes down the pipeline from here, or from the last flush if the pipeline
        // had nothing else to do by then.
        var error = new ErrorMessage { Error = $"Send.RabbitMQ couldn't publish it: {why}", Exception = done.Exception?.GetBaseException(), Parents = new Parents(message) };
        if (outlet?.Emit(error) != true)
            _unsent.Enqueue(error);
    }

    private static string Why(Exception? exception, string exchange, string routingKey) => exception switch
    {
        PublishException { IsReturn: true } =>
            $"the broker couldn't route it anywhere from {(exchange.Length == 0 ? "the default exchange" : $"exchange {exchange}")} with routing key \"{routingKey}\"",
        PublishException => "the broker refused it (a nack)",
        AlreadyClosedException or OperationInterruptedException => $"the connection closed before the broker confirmed it ({exception.Message})",
        null => "it was cancelled",
        _ => exception.Message,
    };

    private BasicProperties Properties(Message message, Payload payload)
    {
        var properties = new BasicProperties
        {
            ContentType = payload.ContentType,
            DeliveryMode = parameters.Persistent ? DeliveryModes.Persistent : DeliveryModes.Transient,
            MessageId = parameters.MessageId?.Evaluate(message) ?? message.Id.ToString(),
            Timestamp = new AmqpTimestamp(message.Created.Ticks == 0 ? DateTimeOffset.UtcNow.ToUnixTimeSeconds() : new DateTimeOffset(message.Created).ToUnixTimeSeconds()),
            AppId = "meep",
        };
        if (parameters.CorrelationId?.Evaluate(message) is { } correlation)
            properties.CorrelationId = correlation;
        if (parameters.ReplyTo?.Evaluate(message) is { } replyTo)
            properties.ReplyTo = replyTo;
        if (parameters.Type?.Evaluate(message) is { } type)
            properties.Type = type;
        return properties;
    }

    // A channel with publisher confirms for the login, made the first time and kept.
    private async Task<Publisher> PublisherAsync(RabbitLogin login, ModuleContext context, Message message, CancellationToken cancellationToken)
    {
        if (_publishers.TryGetValue(login.Key, out var publisher) && !publisher.Channel.IsClosed)
            return publisher;
        if (publisher is not null)
        {
            // A channel the broker closed, as it does for a publish to an exchange that isn't there, doesn't recover.
            _publishers.Remove(login.Key);
            await DisposeAsync(publisher).ConfigureAwait(false);
        }
        var use = await RabbitConnections.For(context).OpenAsync(login, context, message, cancellationToken).ConfigureAwait(false);
        try
        {
            var options = new CreateChannelOptions(publisherConfirmationsEnabled: true, publisherConfirmationTrackingEnabled: true);
            var channel = await use.Connection.CreateChannelAsync(options, cancellationToken).ConfigureAwait(false);
            _publishers[login.Key] = publisher = new Publisher(use, channel);
            return publisher;
        }
        catch
        {
            use.Dispose();
            throw;
        }
    }

    /// <summary>Waits a while for what's still waiting for the broker, then closes its channels.</summary>
    public async ValueTask DisposeAsync()
    {
        await DrainAsync(TimeProvider.System, CancellationToken.None).ConfigureAwait(false);
        while (_unsent.TryDequeue(out var error))
            _context?.Notice(error.Error); // too late to go down the pipeline, so it's said instead
        foreach (var publisher in _publishers.Values)
            await DisposeAsync(publisher).ConfigureAwait(false);
        _publishers.Clear();
        _room.Dispose();
    }

    private static async Task DisposeAsync(Publisher publisher)
    {
        try
        {
            await publisher.Channel.DisposeAsync().ConfigureAwait(false);
        }
        catch (Exception exception) when (Failure(exception))
        {
            // The connection has gone already.
        }
        publisher.Use.Dispose();
    }

    private static bool Failure(Exception exception) =>
        exception is BrokerUnreachableException or AlreadyClosedException or OperationInterruptedException
            or System.Net.Sockets.SocketException or IOException or TimeoutException or InvalidOperationException;
}

/// <summary>Parameters for <see cref="RabbitSend"/>.</summary>
public sealed record RabbitSendParameters
{
    /// <summary>The broker, as <c>amqp://host</c> or <c>amqps://host</c>, with a port and virtual host if they aren't the usual.</summary>
    [Positional]
    public required Computed<string> Url { get; init; }

    /// <summary>The exchange to publish to: the default exchange, which routes to the queue the routing key names, unless given.</summary>
    public Computed<string>? Exchange { get; init; }

    /// <summary>The routing key, which the exchange routes by: empty unless given.</summary>
    public Computed<string>? RoutingKey { get; init; }

    /// <summary>A queue to publish straight to, through the default exchange: the same as <c>routing-key=</c> with no exchange.</summary>
    public Computed<string>? Queue { get; init; }

    /// <summary>What to publish: the message's body, JSON or text unless given.</summary>
    public Computed<string>? Text { get; init; }

    /// <summary>The body's media type: the message's own, or <c>text/plain</c> or <c>application/json</c>, unless given.</summary>
    public Computed<string>? ContentType { get; init; }

    /// <summary>The message ID: the Meep message's ID unless given.</summary>
    public Computed<string>? MessageId { get; init; }

    /// <summary>A correlation ID, as a request's reply carries, or a request carries for its reply.</summary>
    public Computed<string>? CorrelationId { get; init; }

    /// <summary>The queue a reply should go to, for a request.</summary>
    public Computed<string>? ReplyTo { get; init; }

    /// <summary>A name for the kind of message, for the consumer.</summary>
    public Computed<string>? Type { get; init; }

    /// <summary>
    /// Whether the broker should refuse a message it can't route to any queue, rather than drop it quietly: true unless
    /// given. With <c>false</c>, Confirm passes on a message the broker took and threw away.
    /// </summary>
    public bool Mandatory { get; init; } = true;

    /// <summary>Whether the broker keeps the message across a restart (on a durable queue): true unless given.</summary>
    public bool Persistent { get; init; } = true;

    /// <summary>The name of the secret in Meep's vault holding the password (<c>meep secrets set</c>).</summary>
    public string? Secret { get; init; }

    /// <summary>The user to connect as, if the address doesn't say: <c>guest</c> unless given.</summary>
    public string? User { get; init; }

    /// <summary>How many messages may wait for the broker's confirm at once, 256 unless given.</summary>
    public int MaxUnconfirmed
    {
        get;
        init => field = value > 0 ? value : throw new ArgumentOutOfRangeException(nameof(MaxUnconfirmed), "max-unconfirmed must be at least 1.");
    } = 256;
}
