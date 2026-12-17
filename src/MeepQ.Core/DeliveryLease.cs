using Meep2.SDK.Messages;

namespace MeepQ;

/// <summary>
/// What a queue's Listen does with a message nothing acknowledged or rejected, once everything made from it has left
/// the pipeline: <c>unacked=</c>.
/// </summary>
public enum Unacked
{
    /// <summary>Rejects it without requeueing, so it goes to the queue's dead-letter queue, if it has one. The default.</summary>
    Reject,

    /// <summary>Puts it back on the queue to be delivered again.</summary>
    Requeue,

    /// <summary>Acknowledges it, as if an Ack had: for a pipeline that doesn't place Ack itself.</summary>
    Ack,
}

/// <summary>
/// The lease a queue's Listen emits each message with, so Meep's <c>Ack</c> can settle it (<see cref="IAckLease"/>).
/// It settles a message once, whichever comes first: an <c>Ack</c>, or what <see cref="Unacked"/> says once the message
/// and everything made from it have left the pipeline. A broker subclass says how to acknowledge and reject.
/// </summary>
/// <remarks>
/// When the pipeline is stopping, a message nothing settled is left alone: the broker delivers it again once the
/// connection closes, which is what a stop that interrupted it should mean.
/// </remarks>
public abstract class DeliveryLease : Lease, IAckLease
{
    private readonly Unacked _unacked;
    private readonly CancellationToken _stopping;
    private readonly Action<string>? _unsettled;
    private int _settled;

    /// <param name="unacked">What to do with a message nothing settled.</param>
    /// <param name="stopping">The pipeline's <c>Stopping</c> token: once it fires, a message nothing settled is left alone.</param>
    /// <param name="unsettled">Told, with what was done, when a message is settled because nothing else did, so the Listen can say so.</param>
    protected DeliveryLease(Unacked unacked, CancellationToken stopping, Action<string>? unsettled = null)
    {
        _unacked = unacked;
        _stopping = stopping;
        _unsettled = unsettled;
    }

    /// <inheritdoc/>
    public bool IsSettled => Volatile.Read(ref _settled) != 0;

    /// <inheritdoc/>
    public async ValueTask<bool> AckAsync(Message message, CancellationToken cancellationToken)
    {
        if (!TakeSettling())
            return false;
        return await AcknowledgeAsync(cancellationToken).ConfigureAwait(false);
    }

    /// <inheritdoc/>
    public async ValueTask<bool> RejectAsync(Message message, bool requeue, string? reason, CancellationToken cancellationToken)
    {
        if (!TakeSettling())
            return false;
        return await RejectAsync(requeue, reason, cancellationToken).ConfigureAwait(false);
    }

    /// <summary>Acknowledges the message to the broker.</summary>
    /// <returns>True if the broker was told; false if it couldn't be, as after a reconnect, so the broker will deliver it again.</returns>
    protected abstract ValueTask<bool> AcknowledgeAsync(CancellationToken cancellationToken);

    /// <summary>Rejects the message to the broker, perhaps requeueing it.</summary>
    /// <returns>True if the broker was told; false if it couldn't be, as after a reconnect, so the broker will deliver it again.</returns>
    protected abstract ValueTask<bool> RejectAsync(bool requeue, string? reason, CancellationToken cancellationToken);

    /// <summary>Settles a message nothing else did, as <see cref="Unacked"/> says, then closes.</summary>
    protected override async ValueTask OnFinishedAsync()
    {
        try
        {
            if (!_stopping.IsCancellationRequested && TakeSettling())
            {
                var done = _unacked switch
                {
                    Unacked.Ack => await AcknowledgeAsync(CancellationToken.None).ConfigureAwait(false),
                    Unacked.Requeue => await RejectAsync(requeue: true, "nothing acknowledged it", CancellationToken.None).ConfigureAwait(false),
                    _ => await RejectAsync(requeue: false, "nothing acknowledged it", CancellationToken.None).ConfigureAwait(false),
                };
                if (done)
                    _unsettled?.Invoke(_unacked switch { Unacked.Ack => "acknowledged", Unacked.Requeue => "requeued", _ => "rejected" });
            }
        }
        finally
        {
            await CloseAsync().ConfigureAwait(false);
        }
    }

    /// <inheritdoc/>
    protected override ValueTask OnClosedAsync() => ValueTask.CompletedTask;

    private bool TakeSettling() => Interlocked.Exchange(ref _settled, 1) == 0;
}
