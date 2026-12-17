using Meep2.SDK.Messages;
using MeepQ.RabbitMQ.Tests.Support;

namespace MeepQ.RabbitMQ.Tests;

/// <summary>Send.RabbitMQ and Meep's Confirm: publisher confirms.</summary>
public class SendTests
{
    [Test]
    public async Task Publishes_and_Confirm_passes_each_message_on_once_the_broker_has_it()
    {
        await using var queue = await Broker.QueueAsync("send");

        await using (var run = await MeepRun.StartAsync($"""
            Interval 1ms count=3
                Send "{"{broker}"}" queue="{queue.Name}" text="tick" {"{login}"}
                    Confirm
                        Sink
            """))
        {
            await run.WaitUntilAsync(r => r.At("Sink").Count == 3);
            await Assert.That(run.Errors).IsEqualTo("");
        }

        await Assert.That(await Broker.TestQueue.DrainAsync(queue.Name)).IsEquivalentTo(["tick", "tick", "tick"]);
    }

    [Test]
    public async Task Confirm_makes_an_error_of_a_message_the_broker_couldnt_route()
    {
        await using var run = await MeepRun.StartAsync($"""
            Interval 1ms count=1
                Send "{"{broker}"}" exchange="amq.direct" routing-key="meepq-nowhere" text="lost" {"{login}"}
                    Confirm within=5s
                        Sink
            """);

        await run.WaitUntilAsync(r => r.At("Sink").Count == 1);
        var error = run.At("Sink").OfType<ErrorMessage>().Single();
        await Assert.That(error.Error).Contains("couldn't route it anywhere from exchange amq.direct");
    }

    [Test]
    public async Task Without_Confirm_a_message_the_broker_couldnt_route_becomes_an_error_anyway()
    {
        await using var run = await MeepRun.StartAsync($"""
            Interval 1ms count=1
                Send "{"{broker}"}" exchange="amq.direct" routing-key="meepq-nowhere" text="lost" {"{login}"}
                    Sink
            """);

        await run.WaitUntilAsync(r => r.At("Sink").OfType<ErrorMessage>().Any());
        await Assert.That(run.At("Sink").OfType<ErrorMessage>().Single().Error).Contains("couldn't publish it: the broker couldn't route it");
    }

    [Test]
    public async Task Publishes_a_messages_JSON_with_its_media_type()
    {
        await using var queue = await Broker.QueueAsync("json");
        await using var source = await Broker.QueueAsync("json-source");
        await source.PublishAsync("""{"region":"north","total":12}""");

        await using (var run = await MeepRun.StartAsync($"""
            Listen "{"{broker}"}" queue="{source.Name}" {"{login}"}
                Extract "$"
                    Send "{"{broker}"}" queue="{queue.Name}" {"{login}"}
                        Confirm
                            Ack
                                Sink
            """))
        {
            await run.WaitUntilAsync(r => r.At("Sink").Count == 1);
        }

        await Assert.That(await Broker.TestQueue.DrainAsync(queue.Name)).IsEquivalentTo(["""{"region":"north","total":12}"""]);
    }

    [Test]
    public async Task Refuses_both_a_queue_and_an_exchange()
    {
        var thrown = await Assert.ThrowsAsync<InvalidOperationException>(() => MeepRun.StartAsync("""
            Interval 1ms count=1
                Send "{broker}" queue="a" exchange="b" {login}
            """));
        await Assert.That(thrown!.Message).Contains("not both");
    }
}
