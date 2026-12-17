# MeepQ

Message queues and brokers for [Meep](../Meep2) pipelines, starting with RabbitMQ. Each broker gets its own plugin, which adds `Listen` and `Send` inflections. Meep's core `Ack`, `Reject` and `Confirm` verbs settle what they take and publish, following RabbitMQ's [Consumer Acknowledgements and Publisher Confirms](https://www.rabbitmq.com/docs/confirms). The pipeline's author decides where a message counts as consumed, and where a publish counts as done.

| Plugin | Package | Adds |
|---|---|---|
| RabbitMQ | `MeepQ.RabbitMQ` | `Listen.RabbitMQ`, `Send.RabbitMQ`, the `RabbitDelivery` message |

## An example

```
#plugin nuget:MeepQ.RabbitMQ 0.1.0

Listen "amqp://localhost" queue="orders" user="meep" secret="rabbit" as Orders
    Extract "$.items[*]"
        Send "amqp://localhost" queue="shipping" user="meep" secret="rabbit"
            Confirm within=5s
                Batch by fam.Orders
                    Ack
```

This pipeline takes each order and publishes each of its items. It acknowledges the order only once the broker has confirmed every item. If the pipeline stops part way, the broker delivers the order again. If the broker won't take an item, `Confirm` turns the item into an error, and `Ack` rejects the order. [examples/orders.meep](examples/orders.meep) is a version you can run.

## Listen.RabbitMQ

`Listen "amqp://host" queue="name"` takes messages from a queue as `RabbitDelivery` messages. A message's body is its `Text`, so `Extract` reads it as it would any text. Its other properties are `ContentType`, `Headers`, `Exchange`, `RoutingKey`, `MessageId`, `CorrelationId`, `ReplyTo`, `Redelivered`, `Timestamp` and the rest.

| Parameter | Meaning |
|---|---|
| `queue` | The queue (required). |
| `user`, `secret` | Who to connect as. `secret` names the password in Meep's vault (`meep secrets set rabbit`). Without them it connects as `guest`, which RabbitMQ allows only from the broker's own machine. A password written in the address is refused. |
| `prefetch` | How many unsettled messages the broker hands over at once: 32. A slow pipeline slows the queue down instead of dropping messages. |
| `unacked` | What happens to a message nothing acknowledged once the pipeline has finished with it. `reject` (the default) sends it to the queue's dead-letter queue, if it has one. `requeue` delivers it again. `ack` acknowledges it, for a pipeline with no `Ack`. Listen says once when it does this. |
| `declare` | Creates the queue, as a durable quorum queue, if it isn't there. Without it, a missing queue is an error. |

Each message carries a lease. Meep's `Ack` acknowledges it there, or rejects it if the message is an error. Meep's `Reject` rejects a message the pipeline decides against: `Reject` sends it to the dead-letter queue, and `Reject requeue=true delay=30s` has it delivered again after 30 seconds. Give a requeue a delay, or the message comes straight back and soon uses up the quorum queue's delivery limit. `Send` with no address replies to the message's `reply-to` queue, with its correlation ID, for request and reply over RabbitMQ.

If the broker can't be reached, Listen says so and tries again, waiting longer each time, up to 30 seconds. After a dropped connection, the client reconnects on its own. Messages that weren't settled before the drop come again with `Redelivered` true. An `Ack` of the old copy does nothing, rather than acknowledging the wrong message. When the pipeline stops, unsettled messages are left for the broker to deliver again.

## Send.RabbitMQ

`Send "amqp://host" queue="name"` publishes to a queue through the default exchange. `exchange=` and `routing-key=` publish to an exchange instead. Every Send is a passthrough, so messages go on downstream before they're published. Put `Confirm` under it to wait for the broker.

| Parameter | Meaning |
|---|---|
| `queue`, or `exchange` and `routing-key` | Where to publish. |
| `text`, `content-type` | What to publish. By default it's the message's body (a delivery or an HTTP request), or its JSON, or its text. |
| `message-id`, `correlation-id`, `reply-to`, `type` | Message properties. The message ID defaults to the Meep message's. |
| `persistent` | Whether the broker keeps the message across a restart: true. |
| `mandatory` | Whether the broker refuses a message it can't route anywhere, rather than quietly dropping it: true. |
| `max-unconfirmed` | How many publishes may wait for the broker at once: 256. |
| `user`, `secret` | As for Listen. |

Publisher confirms are always on. A message stays in flight until the broker has answered, leases and all. So a pipeline doesn't finish before its publishes are confirmed, and the delivery a message came from isn't settled before then either. Without a `Confirm` below it, a message the broker refuses becomes an error, emitted when the broker says.

## Building and testing

MeepQ builds against Meep2's source in `../Meep2`. Give another place with `-p:Meep2Root=…` or the `Meep2Root` environment variable:

```bash
dotnet build MeepQ.slnx
```

The tests run against a real broker. With `MEEPQ_BROKER` set to an address with a test login, they use the broker already running there:

```bash
MEEPQ_BROKER=amqp://meep:meep@127.0.0.1:5672 dotnet test --project tests/MeepQ.RabbitMQ.Tests
```

Without it, Testcontainers starts a `rabbitmq:latest` container for the run (`MEEPQ_RABBITMQ_IMAGE` chooses another image). A broker for trying things out, with the management UI on port 15672:

```bash
docker run -d --name meepq-rabbitmq -p 127.0.0.1:5672:5672 -p 127.0.0.1:15672:15672 -e RABBITMQ_DEFAULT_USER=meep -e RABBITMQ_DEFAULT_PASS=meep rabbitmq:latest
```

```bash
docker exec meepq-rabbitmq rabbitmq-plugins enable rabbitmq_management
```

RabbitMQ 4 refuses temporary queues that other connections can use, so the tests make durable quorum queues and delete them afterwards.

## Adding a broker

A new broker is a project of its own, `MeepQ.<Broker>`, alongside `MeepQ.Core`:

- **Listen:** derive its lease from `DeliveryLease` (in Core). It settles a message once, carries out `unacked=`, and leaves messages alone when the pipeline stops. Meep's `Ack` then works with it unchanged.
- **Send:** take the receipt with `context.DeferReceipt()` while handling a message, and settle it with `Confirm()` or `Fail(why)` when the broker answers. Meep's `Confirm` then works with it unchanged. Keep the message (`context.Keep`) until the broker answers, and let it go then.
- **Payloads:** `Payload.ForAsync` (Core) turns a message into bytes the way Meep's own Sends do.

See Meep2's `docs/Design/Chat/acknowledgements.md` for how `Ack` and `Confirm` work.
