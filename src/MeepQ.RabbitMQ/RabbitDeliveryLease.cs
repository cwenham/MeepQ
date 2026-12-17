using Meep2.SDK.Messages;
using RabbitMQ.Client;

namespace MeepQ.RabbitMQ;

/// <summary>
/// The channel a Listen consumes on, with a count of the times it has been lost. A delivery's tag means something only
/// on the channel it came on, before it was lost: after the client reconnects, tags start again, so acknowledging an
/// old one would acknowledge the wrong message.
/// </summary>
internal sealed class ConsumerChannel
{
    private long _losses;

    public ConsumerChannel(IChannel channel)
    {
        Channel = channel;
        channel.ChannelShutdownAsync += (_, _) =>
        {
            Interlocked.Increment(ref _losses);
            return Task.CompletedTask;
        };
    }

    public IChannel Channel { get; }

    /// <summary>Which life of the channel this is, to give each delivery.</summary>
    public long Generation => Interlocked.Read(ref _losses);

    /// <summary>Whether a delivery from this life of the channel can still be settled.</summary>
    public bool Owns(long generation) => generation == Generation && Channel.IsOpen;
}

/// <summary>
/// The lease each message from <c>Listen.RabbitMQ</c> carries: Meep's <c>Ack</c> acknowledges or rejects the delivery
/// through it (<see cref="IAckLease"/>), and <c>Send</c> without an address replies to its <c>reply-to</c> queue
/// (<see cref="IReplyLease"/>), with its correlation ID, for request and reply.
/// </summary>
internal sealed class RabbitDeliveryLease(ConsumerChannel channel, ulong tag, RabbitDelivery delivery, Unacked unacked, CancellationToken stopping, Action<string> unsettled)
    : DeliveryLease(unacked, stopping, unsettled), IReplyLease
{
    private readonly long _generation = channel.Generation;

    /// <inheritdoc/>
    protected override async ValueTask<bool> AcknowledgeAsync(CancellationToken cancellationToken)
    {
        if (!channel.Owns(_generation))
            return false;
        await channel.Channel.BasicAckAsync(tag, multiple: false, cancellationToken).ConfigureAwait(false);
        return true;
    }

    /// <inheritdoc/>
    protected override async ValueTask<bool> RejectAsync(bool requeue, string? reason, CancellationToken cancellationToken)
    {
        if (!channel.Owns(_generation))
            return false;
        await channel.Channel.BasicNackAsync(tag, multiple: false, requeue, cancellationToken).ConfigureAwait(false);
        return true;
    }

    /// <summary>Publishes a reply to the delivery's <c>reply-to</c> queue, with its correlation ID and the status as a header.</summary>
    public async Task ReplyAsync(Message message, string? text, int status, string? contentType, CancellationToken cancellationToken)
    {
        if (delivery.ReplyTo is not { Length: > 0 } replyTo)
            throw new InvalidOperationException($"The message from {delivery.Queue} has no reply-to, so there's nowhere to send a reply.");
        var payload = await Payload.ForAsync(message, text, contentType, cancellationToken).ConfigureAwait(false);
        var properties = new BasicProperties
        {
            CorrelationId = delivery.CorrelationId,
            ContentType = payload.ContentType,
            Headers = new Dictionary<string, object?> { ["status"] = status },
        };
        await channel.Channel.BasicPublishAsync("", replyTo, mandatory: false, properties, payload.Body, cancellationToken).ConfigureAwait(false);
    }

    public override string ToString() => $"delivery {tag} from {delivery.Queue} ({(IsSettled ? "settled" : "open")})";
}
