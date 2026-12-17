using Meep2.SDK.Messages;
using MeepQ.RabbitMQ.Tests.Support;
using RabbitMQ.Client;

namespace MeepQ.RabbitMQ.Tests;

/// <summary>Listen.RabbitMQ and Meep's Ack: consumer acknowledgements.</summary>
public class ListenTests
{
    [Test]
    public async Task Takes_messages_from_a_queue_and_Ack_acknowledges_them()
    {
        await using var queue = await Broker.QueueAsync("listen");
        await queue.PublishAsync("one", "two", "three");

        await using (var run = await MeepRun.StartAsync($"""
            Listen "{"{broker}"}" queue="{queue.Name}" {"{login}"}
                Ack
                    Sink
            """))
        {
            await run.WaitUntilAsync(r => r.At("Sink").Count == 3);
            await Assert.That(run.At("Sink").Cast<RabbitDelivery>().Select(d => d.Text)).IsEquivalentTo(["one", "two", "three"]);
            await Assert.That(run.Errors).IsEqualTo("");
        }

        // Acknowledged, so nothing comes back once the consumer has gone.
        await Assert.That(await Broker.TestQueue.ReadyAsync(queue.Name)).IsEqualTo(0u);
    }

    [Test]
    public async Task Gives_each_delivery_its_properties()
    {
        await using var queue = await Broker.QueueAsync("properties");
        var properties = new BasicProperties
        {
            ContentType = "application/json",
            CorrelationId = "c-42",
            MessageId = "m-7",
            ReplyTo = "answers",
            Headers = new Dictionary<string, object?> { ["region"] = "north", ["tries"] = 3 },
        };
        await queue.PublishAsync(["""{"order":1}"""], properties);

        await using var run = await MeepRun.StartAsync($"""
            Listen "{"{broker}"}" queue="{queue.Name}" {"{login}"}
                Ack
                    Sink
            """);
        await run.WaitUntilAsync(r => r.At("Sink").Count == 1);

        var delivery = (RabbitDelivery)run.At("Sink")[0];
        await Assert.That(delivery.Text).IsEqualTo("""{"order":1}""");
        await Assert.That(delivery.Queue).IsEqualTo(queue.Name);
        await Assert.That(delivery.ContentType).IsEqualTo("application/json");
        await Assert.That(delivery.CorrelationId).IsEqualTo("c-42");
        await Assert.That(delivery.MessageId).IsEqualTo("m-7");
        await Assert.That(delivery.ReplyTo).IsEqualTo("answers");
        await Assert.That(delivery.Headers["region"]).IsEqualTo("north");
        await Assert.That(delivery.Headers["tries"]).IsEqualTo(3);
        await Assert.That(delivery.Redelivered).IsFalse();
    }

    [Test]
    public async Task Rejects_what_nothing_acknowledges_to_the_dead_letter_queue_and_says_so()
    {
        await using var queue = await Broker.QueueAsync("unacked", deadLetters: true);
        await queue.PublishAsync("a", "b");

        await using var run = await MeepRun.StartAsync($"""
            Listen "{"{broker}"}" queue="{queue.Name}" {"{login}"}
                Sink
            """);

        var dead = await Broker.TestQueue.WaitForAsync(queue.DeadLetter!, 2);
        await Assert.That(dead).IsEquivalentTo(["a", "b"]);
        await Assert.That(string.Join("\n", run.Notices)).Contains("because nothing acknowledged it");
    }

    [Test]
    public async Task Acknowledges_what_finishes_when_unacked_says_ack()
    {
        await using var queue = await Broker.QueueAsync("autoack", deadLetters: true);
        await queue.PublishAsync("a", "b");

        await using (var run = await MeepRun.StartAsync($"""
            Listen "{"{broker}"}" queue="{queue.Name}" {"{login}"} unacked=ack
                Sink
            """))
        {
            await run.WaitUntilAsync(r => r.At("Sink").Count == 2);
            await Task.Delay(200);
        }

        await Assert.That(await Broker.TestQueue.ReadyAsync(queue.Name)).IsEqualTo(0u);
        await Assert.That(await Broker.TestQueue.ReadyAsync(queue.DeadLetter!)).IsEqualTo(0u);
    }

    [Test]
    public async Task Ack_rejects_a_message_the_pipeline_failed_on()
    {
        await using var queue = await Broker.QueueAsync("failed", deadLetters: true);
        await queue.PublishAsync("""{"ok":true}""", "not json");

        await using var run = await MeepRun.StartAsync($"""
            Listen "{"{broker}"}" queue="{queue.Name}" {"{login}"}
                Extract "$.ok"
                    Ack
            """);

        await Assert.That(await Broker.TestQueue.WaitForAsync(queue.DeadLetter!, 1)).IsEquivalentTo(["not json"]);
        await Task.Delay(200);
        await Assert.That(await Broker.TestQueue.ReadyAsync(queue.Name)).IsEqualTo(0u);
    }

    [Test]
    public async Task Leaves_unsettled_messages_for_the_broker_to_deliver_again_when_the_pipeline_stops()
    {
        await using var queue = await Broker.QueueAsync("stopping", deadLetters: true);
        await queue.PublishAsync("a");

        // A batch holds the message until the pipeline stops, so it's still unsettled then.
        await using (var run = await MeepRun.StartAsync($"""
            Listen "{"{broker}"}" queue="{queue.Name}" {"{login}"}
                Batch 100
                    Sink
            """))
        {
            var deadline = DateTime.UtcNow.AddSeconds(10);
            while (await Broker.TestQueue.ReadyAsync(queue.Name) > 0 && DateTime.UtcNow < deadline)
                await Task.Delay(50);
            await Task.Delay(200);
        }

        // Stopped mid-way, the message wasn't rejected: it's back on the queue, not dead-lettered.
        await Assert.That(await Broker.TestQueue.ReadyAsync(queue.DeadLetter!)).IsEqualTo(0u);
        await Assert.That(await Broker.TestQueue.WaitForAsync(queue.Name, 1)).IsEquivalentTo(["a"]);
    }

    [Test]
    public async Task Says_when_the_queue_isnt_there()
    {
        await using var run = await MeepRun.StartAsync($"""
            Listen "{"{broker}"}" queue="meepq-no-such-queue" {"{login}"}
                Sink
            """);

        await run.WaitUntilAsync(r => r.Errors.Contains("There's no queue called meepq-no-such-queue"));
    }

    [Test]
    public async Task Says_when_the_secret_is_needed_but_not_named()
    {
        var broker = await Broker.GetAsync();
        var thrown = await Assert.ThrowsAsync<InvalidOperationException>(() => MeepRun.StartAsync($"""
            Listen "{broker.Address}" queue="orders" user="meep"
                Sink
            """));
        await Assert.That(thrown!.Message).Contains("needs secret=");
    }
}
