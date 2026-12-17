using System.Text;
using Meep2.SDK.Messages;
using RabbitMQ.Client;
using RabbitMQ.Client.Events;

namespace MeepQ.RabbitMQ;

/// <summary>
/// A message taken from a RabbitMQ queue by <c>Listen.RabbitMQ</c>. Its body is <see cref="Text"/> (as UTF-8), so
/// <c>Extract</c> reads it as it would any text, and <see cref="Payload"/> as bytes. Acknowledge it with <c>Ack</c>.
/// </summary>
public sealed record RabbitDelivery : Message, IHasText, IHasPayload
{
    private string? _text;

    /// <summary>The body, as bytes.</summary>
    public ReadOnlyMemory<byte> Payload { get; init; }

    /// <summary>The body as text, read as UTF-8.</summary>
    public string Text => _text ??= Encoding.UTF8.GetString(Payload.Span);

    /// <summary>The body's media type, if the publisher said, such as <c>application/json</c>.</summary>
    public string? ContentType { get; init; }

    /// <summary>The body's encoding, if the publisher said, such as <c>gzip</c>.</summary>
    public string? ContentEncoding { get; init; }

    /// <summary>The queue it was taken from.</summary>
    public string Queue { get; init; } = "";

    /// <summary>The exchange it was published to; empty for the default exchange.</summary>
    public string Exchange { get; init; } = "";

    /// <summary>The routing key it was published with.</summary>
    public string RoutingKey { get; init; } = "";

    /// <summary>Whether the broker has delivered it before, to this pipeline or another consumer, without it being acknowledged.</summary>
    public bool Redelivered { get; init; }

    /// <summary>The publisher's ID for it, if it gave one.</summary>
    public string? MessageId { get; init; }

    /// <summary>The ID of the request it answers, or for a request, the ID its reply should carry.</summary>
    public string? CorrelationId { get; init; }

    /// <summary>Where a reply should go, for a request: a queue's name. <c>Send</c> without an address replies there.</summary>
    public string? ReplyTo { get; init; }

    /// <summary>The publisher's name for the kind of message, if it gave one.</summary>
    public string? Type { get; init; }

    /// <summary>The application that published it, if it said.</summary>
    public string? AppId { get; init; }

    /// <summary>The user that published it, if the broker checked it.</summary>
    public string? UserId { get; init; }

    /// <summary>When the publisher said it was made, if it did.</summary>
    public DateTimeOffset? Timestamp { get; init; }

    /// <summary>Its priority, 0 to 255, if it has one.</summary>
    public int? Priority { get; init; }

    /// <summary>Whether it was published to survive a broker restart.</summary>
    public bool Persistent { get; init; }

    /// <summary>
    /// Its headers. Text arrives from RabbitMQ as bytes and is given here as text; numbers, true and false, times and
    /// lists as themselves.
    /// </summary>
    public IReadOnlyDictionary<string, object?> Headers { get; init; } = new Dictionary<string, object?>();

    /// <summary>"orders: {…}", shortened.</summary>
    public override string ToString() => $"{Queue}: {(Text.Length > 80 ? Text[..80] + "…" : Text)}";

    /// <summary>Makes one from a delivery, copying its body, which RabbitMQ lends only while the delivery is handled.</summary>
    internal static RabbitDelivery From(BasicDeliverEventArgs delivery, string queue)
    {
        var properties = delivery.BasicProperties;
        return new RabbitDelivery
        {
            Payload = delivery.Body.ToArray(),
            ContentType = properties.IsContentTypePresent() ? properties.ContentType : null,
            ContentEncoding = properties.IsContentEncodingPresent() ? properties.ContentEncoding : null,
            Queue = queue,
            Exchange = delivery.Exchange,
            RoutingKey = delivery.RoutingKey,
            Redelivered = delivery.Redelivered,
            MessageId = properties.IsMessageIdPresent() ? properties.MessageId : null,
            CorrelationId = properties.IsCorrelationIdPresent() ? properties.CorrelationId : null,
            ReplyTo = properties.IsReplyToPresent() ? properties.ReplyTo : null,
            Type = properties.IsTypePresent() ? properties.Type : null,
            AppId = properties.IsAppIdPresent() ? properties.AppId : null,
            UserId = properties.IsUserIdPresent() ? properties.UserId : null,
            Timestamp = properties.IsTimestampPresent() ? DateTimeOffset.FromUnixTimeSeconds(properties.Timestamp.UnixTime) : null,
            Priority = properties.IsPriorityPresent() ? properties.Priority : null,
            Persistent = properties.Persistent,
            Headers = HeadersOf(properties.Headers),
        };
    }

    private static Dictionary<string, object?> HeadersOf(IDictionary<string, object?>? headers)
    {
        var result = new Dictionary<string, object?>(StringComparer.Ordinal);
        if (headers is null)
            return result;
        foreach (var (name, value) in headers)
            result[name] = Plain(value);
        return result;
    }

    // AMQP's values as an expression can use them: long strings come as bytes.
    private static object? Plain(object? value) => value switch
    {
        byte[] bytes => Encoding.UTF8.GetString(bytes),
        AmqpTimestamp time => DateTimeOffset.FromUnixTimeSeconds(time.UnixTime),
        IDictionary<string, object?> table => HeadersOf(table),
        System.Collections.IList list => list.Cast<object?>().Select(Plain).ToList(),
        _ => value,
    };
}
