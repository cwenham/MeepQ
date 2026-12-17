using System.Text;
using RabbitMQ.Client;
using Testcontainers.RabbitMq;

namespace MeepQ.RabbitMQ.Tests.Support;

/// <summary>
/// The broker the tests use. With <c>MEEPQ_BROKER</c> set to an address with a test login, such as
/// <c>amqp://meep:meep@localhost:5672</c>, the one already running there; otherwise one Testcontainers starts in Docker
/// for the run, from the <c>rabbitmq</c> image (<c>MEEPQ_RABBITMQ_IMAGE</c> to choose another).
/// </summary>
public static class Broker
{
    private static readonly SemaphoreSlim s_starting = new(1, 1);
    private static Details? s_details;
    private static RabbitMqContainer? s_container;
    private static IConnection? s_admin;

    /// <summary>Where the broker is, and the login the tests use.</summary>
    /// <param name="Address">Its address as a pipeline writes it, without the login: <c>amqp://localhost:5672</c>.</param>
    /// <param name="User">The user.</param>
    /// <param name="Password">The password, which tests give pipelines through a fake vault.</param>
    public sealed record Details(string Address, string User, string Password);

    /// <summary>The broker, started if need be.</summary>
    public static async Task<Details> GetAsync()
    {
        if (s_details is { } known)
            return known;
        await s_starting.WaitAsync();
        try
        {
            if (s_details is not null)
                return s_details;
            if (Environment.GetEnvironmentVariable("MEEPQ_BROKER") is { Length: > 0 } given)
            {
                var uri = new Uri(given);
                var login = uri.UserInfo.Split(':', 2);
                s_details = new Details($"{uri.Scheme}://{uri.Host}:{(uri.Port > 0 ? uri.Port : 5672)}", Uri.UnescapeDataString(login[0]), login.Length > 1 ? Uri.UnescapeDataString(login[1]) : "");
            }
            else
            {
                s_container = new RabbitMqBuilder(Environment.GetEnvironmentVariable("MEEPQ_RABBITMQ_IMAGE") ?? "rabbitmq:latest")
                    .WithUsername("meep")
                    .WithPassword("meep")
                    .Build();
                await s_container.StartAsync();
                var uri = new Uri(s_container.GetConnectionString());
                s_details = new Details($"amqp://{uri.Host}:{uri.Port}", "meep", "meep");
            }
            return s_details;
        }
        finally
        {
            s_starting.Release();
        }
    }

    /// <summary>A connection of the tests' own, for setting queues up and looking in them.</summary>
    public static async Task<IConnection> AdminAsync()
    {
        if (s_admin is { IsOpen: true } open)
            return open;
        var details = await GetAsync();
        var uri = new Uri(details.Address);
        var factory = new ConnectionFactory { HostName = uri.Host, Port = uri.Port, UserName = details.User, Password = details.Password, ClientProvidedName = "MeepQ tests" };
        return s_admin = await factory.CreateConnectionAsync();
    }

    /// <summary>A new durable quorum queue with a name of its own, and a dead-letter queue for it, deleted when disposed.</summary>
    public static async Task<TestQueue> QueueAsync(string purpose, bool deadLetters = false)
    {
        var connection = await AdminAsync();
        await using var channel = await connection.CreateChannelAsync();
        var name = $"meepq-test-{purpose}-{Guid.NewGuid():N}"[..(24 + purpose.Length)];
        string? deadLetter = null;
        var arguments = new Dictionary<string, object?> { ["x-queue-type"] = "quorum" };
        if (deadLetters)
        {
            deadLetter = name + "-dead";
            await channel.QueueDeclareAsync(deadLetter, durable: true, exclusive: false, autoDelete: false, new Dictionary<string, object?> { ["x-queue-type"] = "quorum" });
            arguments["x-dead-letter-exchange"] = "";
            arguments["x-dead-letter-routing-key"] = deadLetter;
        }
        await channel.QueueDeclareAsync(name, durable: true, exclusive: false, autoDelete: false, arguments);
        return new TestQueue(name, deadLetter);
    }

    /// <summary>A queue a test made, and its dead-letter queue if it has one.</summary>
    public sealed record TestQueue(string Name, string? DeadLetter) : IAsyncDisposable
    {
        /// <summary>Publishes text to it through the default exchange, with publisher confirms.</summary>
        public async Task PublishAsync(params string[] texts) => await PublishAsync(texts, null);

        /// <summary>Publishes text to it with these properties.</summary>
        public async Task PublishAsync(IEnumerable<string> texts, BasicProperties? properties)
        {
            var connection = await AdminAsync();
            await using var channel = await connection.CreateChannelAsync(new CreateChannelOptions(publisherConfirmationsEnabled: true, publisherConfirmationTrackingEnabled: true));
            foreach (var text in texts)
                await channel.BasicPublishAsync("", Name, mandatory: true, properties ?? new BasicProperties(), Encoding.UTF8.GetBytes(text));
        }

        /// <summary>Takes everything waiting in a queue, as text, acknowledging it.</summary>
        public static async Task<List<string>> DrainAsync(string queue)
        {
            var connection = await AdminAsync();
            await using var channel = await connection.CreateChannelAsync();
            var texts = new List<string>();
            while (await channel.BasicGetAsync(queue, autoAck: true) is { } got)
                texts.Add(Encoding.UTF8.GetString(got.Body.Span));
            return texts;
        }

        /// <summary>How many messages are ready in a queue, not counting those delivered and not yet settled.</summary>
        public static async Task<uint> ReadyAsync(string queue)
        {
            var connection = await AdminAsync();
            await using var channel = await connection.CreateChannelAsync();
            return await channel.MessageCountAsync(queue);
        }

        /// <summary>Waits until a queue holds this many ready messages, then takes them.</summary>
        public static async Task<List<string>> WaitForAsync(string queue, int count, TimeSpan? limit = null)
        {
            var deadline = DateTime.UtcNow + (limit ?? TimeSpan.FromSeconds(10));
            while (await ReadyAsync(queue) < count && DateTime.UtcNow < deadline)
                await Task.Delay(50);
            return await DrainAsync(queue);
        }

        /// <summary>Deletes it, and its dead-letter queue.</summary>
        public async ValueTask DisposeAsync()
        {
            var connection = await AdminAsync();
            await using var channel = await connection.CreateChannelAsync();
            await channel.QueueDeleteAsync(Name, ifUnused: false, ifEmpty: false);
            if (DeadLetter is not null)
                await channel.QueueDeleteAsync(DeadLetter, ifUnused: false, ifEmpty: false);
        }
    }
}
