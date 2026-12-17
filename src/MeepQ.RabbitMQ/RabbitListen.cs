using Meep2.SDK.Messages;
using Meep2.SDK.Modules;
using Meep2.SDK.Security;
using RabbitMQ.Client;
using RabbitMQ.Client.Events;

namespace MeepQ.RabbitMQ;

/// <summary>
/// Takes messages from a RabbitMQ queue, as <see cref="RabbitDelivery"/> messages, each with a lease Meep's <c>Ack</c>
/// settles. In Meeplang: <c>Listen "amqp://localhost" queue="orders" secret="rabbit"</c>, then <c>Ack</c> where the
/// pipeline has finished with each message.
/// </summary>
/// <remarks>
/// <para>
/// The broker hands over up to <c>prefetch=</c> (32) messages that haven't been settled yet, and waits for some to be
/// before sending more, so a slow pipeline slows the queue down instead of dropping messages. A message nothing
/// acknowledges or rejects is settled as <c>unacked=</c> says once everything made from it has left the pipeline:
/// rejected (to the queue's dead-letter queue, if it has one) unless it says <c>requeue</c> or <c>ack</c>. When the
/// pipeline stops, what hasn't been settled is left for the broker to deliver again.
/// </para>
/// <para>
/// The password comes from Meep's secrets: <c>secret=</c> names it, and <c>user=</c>, or a user in the address, says
/// whose it is. Without them it connects as <c>guest</c>, which RabbitMQ lets in from the broker's own machine only.
/// If the broker can't be reached, it says so and tries again, waiting longer each time, up to 30 seconds. If the
/// connection drops later, the client reconnects on its own; messages taken before then that weren't settled are
/// delivered again, with <c>Redelivered</c> true, and an <c>Ack</c> of one of them does nothing.
/// </para>
/// </remarks>
[Verb("Listen", Inflection = "RabbitMQ")]
[ChecksPermission(MeepPermissions.NetworkSend, "the broker's host and port")]
[ChecksPermission(MeepPermissions.SecretsRead, "the secret secret= names, holding the broker's password")]
[Role(VerbRole.Inlet)]
[Untrusted]
[Emits(typeof(RabbitDelivery))]
public sealed class RabbitListen(RabbitListenParameters parameters) : ASource, IChosenByParameters<RabbitListenParameters>
{
    private static readonly TimeSpan s_longestWait = TimeSpan.FromSeconds(30);

    private int _noticedUnsettled;

    /// <summary>Takes amqp:// and amqps:// addresses.</summary>
    public static string? WhyNot(RabbitListenParameters parameters, Message message)
    {
        ArgumentNullException.ThrowIfNull(parameters);
        if (!RabbitAddress.TryParse(parameters.Url, out var address, out var why))
            return why;
        return RabbitLogin.For(address!, parameters.User, parameters.Secret).WhyNot();
    }

    /// <inheritdoc/>
    protected override async Task RunAsync(ModuleContext context, CancellationToken cancellationToken)
    {
        RabbitAddress.TryParse(parameters.Url, out var address, out _);
        context.DemandEndpoint(MeepPermissions.NetworkSend, null, address!.Host, address.Port, writtenInFull: true);
        var login = RabbitLogin.For(address, parameters.User, parameters.Secret);

        var wait = TimeSpan.FromSeconds(1);
        while (!cancellationToken.IsCancellationRequested)
        {
            RabbitConnections.Use? use = null;
            try
            {
                use = await RabbitConnections.For(context).OpenAsync(login, context, null, cancellationToken).ConfigureAwait(false);
                await ConsumeAsync(use.Connection, context, cancellationToken).ConfigureAwait(false);
                return;
            }
            catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
            {
                return;
            }
            catch (Exception exception) when (Unreachable(exception))
            {
                context.Notice($"Listen.RabbitMQ couldn't reach {login}: {exception.Message} Trying again in {wait.TotalSeconds:0} s.");
            }
            finally
            {
                use?.Dispose();
            }
            await Task.Delay(wait, context.Time, cancellationToken).ConfigureAwait(false);
            wait = TimeSpan.FromTicks(Math.Min(wait.Ticks * 2, s_longestWait.Ticks));
        }
    }

    // Consumes until the pipeline stops. The connection's own recovery brings the channel and the consumer back after a
    // drop.
    private async Task ConsumeAsync(IConnection connection, ModuleContext context, CancellationToken cancellationToken)
    {
        await using var channel = await connection.CreateChannelAsync(cancellationToken: cancellationToken).ConfigureAwait(false);
        await PrepareQueueAsync(channel, cancellationToken).ConfigureAwait(false);
        await channel.BasicQosAsync(0, parameters.Prefetch, global: false, cancellationToken).ConfigureAwait(false);

        var consuming = new ConsumerChannel(channel);
        var stopping = context.Stopping;
        var consumer = new AsyncEventingBasicConsumer(channel);
        consumer.ReceivedAsync += async (_, delivery) =>
        {
            var message = RabbitDelivery.From(delivery, parameters.Queue);
            try
            {
                // Waiting here holds up the next delivery, and the broker holds back more than prefetch= unsettled.
                await context.WaitForRoomAsync(cancellationToken).ConfigureAwait(false);
            }
            catch (OperationCanceledException)
            {
                return; // stopping: the broker delivers it again
            }
            context.Emit(message, new RabbitDeliveryLease(consuming, delivery.DeliveryTag, message, parameters.Unacked, stopping, what => Unsettled(context, what)));
        };
        var tag = await channel.BasicConsumeAsync(parameters.Queue, autoAck: false, consumer, cancellationToken).ConfigureAwait(false);
        context.Listening($"{parameters.Url.TrimEnd('/')}/{Uri.EscapeDataString(parameters.Queue)}");
        try
        {
            await Task.Delay(Timeout.InfiniteTimeSpan, cancellationToken).ConfigureAwait(false);
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            try
            {
                if (channel.IsOpen)
                    await channel.BasicCancelAsync(tag, noWait: false, CancellationToken.None).ConfigureAwait(false);
            }
            catch (Exception exception) when (Unreachable(exception))
            {
                // Closing the channel cancels it anyway.
            }
        }
    }

    // Makes sure the queue is there: declares it with declare=true, and otherwise only checks, so a mistyped name says
    // so at once instead of waiting for messages that never come.
    private async Task PrepareQueueAsync(IChannel channel, CancellationToken cancellationToken)
    {
        if (parameters.Declare)
        {
            var arguments = new Dictionary<string, object?> { ["x-queue-type"] = "quorum" };
            await channel.QueueDeclareAsync(parameters.Queue, durable: true, exclusive: false, autoDelete: false, arguments, cancellationToken: cancellationToken).ConfigureAwait(false);
            return;
        }
        try
        {
            await channel.QueueDeclarePassiveAsync(parameters.Queue, cancellationToken).ConfigureAwait(false);
        }
        catch (global::RabbitMQ.Client.Exceptions.OperationInterruptedException exception) when (exception.ShutdownReason?.ReplyCode == 404)
        {
            throw new InvalidOperationException($"There's no queue called {parameters.Queue} at {parameters.Url}. Create it, or give Listen declare=true to have it made.", exception);
        }
    }

    // Says once that messages are being settled because nothing acknowledged them, as a pipeline with no Ack would.
    private void Unsettled(ModuleContext context, string what)
    {
        if (Interlocked.Exchange(ref _noticedUnsettled, 1) == 0)
        {
            context.Notice($"Listen.RabbitMQ {what} a message from {parameters.Queue} because nothing acknowledged it by the time the pipeline had finished with it. " +
                "Put an Ack where the pipeline has dealt with each message, or give Listen unacked=ack to acknowledge whatever finishes. (Said once.)");
        }
    }

    private static bool Unreachable(Exception exception) =>
        exception is global::RabbitMQ.Client.Exceptions.BrokerUnreachableException
            or global::RabbitMQ.Client.Exceptions.AlreadyClosedException
            or global::RabbitMQ.Client.Exceptions.OperationInterruptedException
            or System.Net.Sockets.SocketException
            or IOException
            or TimeoutException;
}

/// <summary>Parameters for <see cref="RabbitListen"/>.</summary>
public sealed record RabbitListenParameters
{
    /// <summary>The broker, as <c>amqp://host</c> or <c>amqps://host</c>, with a port and virtual host if they aren't the usual: <c>amqp://host:5673/orders</c>.</summary>
    [Positional]
    public required string Url { get; init; }

    /// <summary>The queue to take messages from.</summary>
    public required string Queue { get; init; }

    /// <summary>The name of the secret in Meep's vault holding the password (<c>meep secrets set</c>).</summary>
    public string? Secret { get; init; }

    /// <summary>The user to connect as, if the address doesn't say: <c>guest</c> unless given.</summary>
    public string? User { get; init; }

    /// <summary>How many messages the broker hands over before some are settled, 32 unless given.</summary>
    public ushort Prefetch
    {
        get;
        init => field = value > 0 ? value : throw new ArgumentOutOfRangeException(nameof(Prefetch), "prefetch must be at least 1.");
    } = 32;

    /// <summary>What to do with a message nothing acknowledged or rejected, once the pipeline has finished with it: reject (the default), requeue, or ack.</summary>
    public Unacked Unacked { get; init; }

    /// <summary>Creates the queue, as a durable quorum queue, if it isn't there. Without it, a queue that isn't there is an error.</summary>
    public bool Declare { get; init; }
}
