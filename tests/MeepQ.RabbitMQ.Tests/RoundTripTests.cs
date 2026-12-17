using System.Text;
using MeepQ.RabbitMQ.Tests.Support;
using RabbitMQ.Client;

namespace MeepQ.RabbitMQ.Tests;

/// <summary>Consume, transform, publish, then acknowledge: Listen, Send, Confirm and Ack together.</summary>
public class RoundTripTests
{
    [Test]
    public async Task Acknowledges_each_message_only_once_what_was_made_from_it_is_confirmed()
    {
        await using var input = await Broker.QueueAsync("in");
        await using var output = await Broker.QueueAsync("out");
        await input.PublishAsync("a", "b", "c");

        await using (var run = await MeepRun.StartAsync($"""
            Listen "{"{broker}"}" queue="{input.Name}" {"{login}"}
                Send "{"{broker}"}" queue="{output.Name}" text="copy of {"{msg.Text}"}" {"{login}"}
                    Confirm
                        Ack
                            Sink
            """))
        {
            await run.WaitUntilAsync(r => r.At("Sink").Count == 3);
            await Assert.That(run.Errors).IsEqualTo("");
        }

        await Assert.That(await Broker.TestQueue.DrainAsync(output.Name)).IsEquivalentTo(["copy of a", "copy of b", "copy of c"]);
        await Assert.That(await Broker.TestQueue.ReadyAsync(input.Name)).IsEqualTo(0u);
    }

    [Test]
    public async Task Rejects_a_message_whose_copy_the_broker_wouldnt_take()
    {
        await using var input = await Broker.QueueAsync("in-fail", deadLetters: true);
        await input.PublishAsync("a");

        await using var run = await MeepRun.StartAsync($"""
            Listen "{"{broker}"}" queue="{input.Name}" {"{login}"}
                Send "{"{broker}"}" exchange="amq.direct" routing-key="meepq-nowhere" {"{login}"}
                    Confirm
                        Ack
            """);

        await Assert.That(await Broker.TestQueue.WaitForAsync(input.DeadLetter!, 1)).IsEquivalentTo(["a"]);
    }

    [Test]
    public async Task Acknowledges_a_message_split_into_pieces_once_every_piece_is_confirmed()
    {
        await using var input = await Broker.QueueAsync("split");
        await using var output = await Broker.QueueAsync("pieces");
        await input.PublishAsync("one\ntwo\nthree");

        await using (var run = await MeepRun.StartAsync($"""
            Listen "{"{broker}"}" queue="{input.Name}" {"{login}"} as Orders
                Extract split=lines
                    Send "{"{broker}"}" queue="{output.Name}" {"{login}"}
                        Confirm
                            Batch by fam.Orders
                                Ack
                                    Sink
            """))
        {
            await run.WaitUntilAsync(r => r.At("Sink").Count == 1);
            await Assert.That(run.Errors).IsEqualTo("");
        }

        await Assert.That(await Broker.TestQueue.DrainAsync(output.Name)).IsEquivalentTo(["one", "two", "three"]);
        await Assert.That(await Broker.TestQueue.ReadyAsync(input.Name)).IsEqualTo(0u);
    }

    [Test]
    public async Task Send_without_an_address_replies_to_a_requests_reply_to_queue()
    {
        await using var requests = await Broker.QueueAsync("rpc");
        await using var replies = await Broker.QueueAsync("rpc-replies");
        await requests.PublishAsync(["ping"], new BasicProperties { ReplyTo = replies.Name, CorrelationId = "call-1" });

        await using var run = await MeepRun.StartAsync($"""
            Listen "{"{broker}"}" queue="{requests.Name}" {"{login}"}
                Send text="pong to {"{msg.Text}"}"
                    Ack
            """);

        var connection = await Broker.AdminAsync();
        await using var channel = await connection.CreateChannelAsync();
        BasicGetResult? reply = null;
        var deadline = DateTime.UtcNow.AddSeconds(10);
        while (reply is null && DateTime.UtcNow < deadline)
        {
            reply = await channel.BasicGetAsync(replies.Name, autoAck: true);
            if (reply is null)
                await Task.Delay(50);
        }

        await Assert.That(reply).IsNotNull();
        await Assert.That(Encoding.UTF8.GetString(reply!.Body.Span)).IsEqualTo("pong to ping");
        await Assert.That(reply.BasicProperties.CorrelationId).IsEqualTo("call-1");
    }
}
