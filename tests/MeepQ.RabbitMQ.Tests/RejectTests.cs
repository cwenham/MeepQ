using System.Diagnostics;
using MeepQ.RabbitMQ.Tests.Support;

namespace MeepQ.RabbitMQ.Tests;

/// <summary>Reject: messages the pipeline decides against, given up on or delivered again later.</summary>
public class RejectTests
{
    [Test]
    public async Task Reject_sends_a_message_the_pipeline_decides_against_to_the_dead_letter_queue()
    {
        await using var input = await Broker.QueueAsync("reject", deadLetters: true);
        await input.PublishAsync("keep", "drop");

        await using (var run = await MeepRun.StartAsync($"""
            Listen "{"{broker}"}" queue="{input.Name}" {"{login}"}
                Where msg.Text == "drop"
                    Reject
                Where msg.Text != "drop"
                    Ack
                        Sink
            """))
        {
            await Assert.That(await Broker.TestQueue.WaitForAsync(input.DeadLetter!, 1)).IsEquivalentTo(["drop"]);
            await run.WaitUntilAsync(r => r.At("Sink").Count == 1);
            await Assert.That(run.Errors).IsEqualTo("");
        }

        await Assert.That(await Broker.TestQueue.ReadyAsync(input.Name)).IsEqualTo(0u);
    }

    [Test]
    public async Task Reject_requeue_with_a_delay_has_the_message_delivered_again_after_the_delay()
    {
        await using var input = await Broker.QueueAsync("requeue");
        await input.PublishAsync("later");

        var clock = Stopwatch.StartNew();
        await using var run = await MeepRun.StartAsync($"""
            Listen "{"{broker}"}" queue="{input.Name}" {"{login}"}
                Reject requeue=true delay=300ms
                    Sink
            """);
        await run.WaitUntilAsync(r => r.At("Sink").Count >= 2);

        // Each delivery is held for the delay before it's given back, so two take at least twice as long.
        await Assert.That(clock.Elapsed).IsGreaterThanOrEqualTo(TimeSpan.FromMilliseconds(600));
        var deliveries = run.At("Sink").OfType<RabbitDelivery>().ToList();
        await Assert.That(deliveries[0].Redelivered).IsFalse();
        await Assert.That(deliveries[1].Redelivered).IsTrue();
        await Assert.That(run.Errors).IsEqualTo("");
    }
}
