using System.Collections.Concurrent;
using System.Text;
using Meep2.Meeplang.Loading;
using Meep2.Meeplang.Parsing;
using Meep2.Meeplang.Syntax;
using Meep2.Modules;
using Meep2.Runtime;
using Meep2.SDK.Messages;
using Meep2.SDK.Modules;
using Meep2.SDK.Secrets;

namespace MeepQ.RabbitMQ.Tests.Support;

/// <summary>Records every message it receives, by the receiving module's name or verb.</summary>
public sealed class Sink(ConcurrentQueue<(string Module, Message Message)> received) : AInflection<Message>
{
    protected override ValueTask HandleAsync(Message message, ModuleContext context, CancellationToken cancellationToken)
    {
        received.Enqueue((context.Module.Name ?? context.Module.Verb, message));
        return ValueTask.CompletedTask;
    }
}

/// <summary>A vault holding one secret, <c>rabbit</c>, the test broker's password.</summary>
public sealed class TestVault(string password) : ISecretStore
{
    private sealed class Held(byte[] bytes) : SecretLease
    {
        public override ReadOnlyMemory<byte> Bytes => bytes;

        public override void Dispose() => Array.Clear(bytes);
    }

    public ValueTask<SecretLease> GetAsync(SecretName name, CancellationToken cancellationToken) =>
        name.ToString() == "rabbit"
            ? ValueTask.FromResult<SecretLease>(new Held(Encoding.UTF8.GetBytes(password)))
            : throw new SecretUnavailableException(name.ToString(), $"There is no secret called {name}.", null);

    public ValueTask<IReadOnlyList<SecretInfo>> ListAsync(CancellationToken cancellationToken) =>
        ValueTask.FromResult<IReadOnlyList<SecretInfo>>([]);
}

/// <summary>
/// A pipeline using the RabbitMQ plugin, running against the test broker. <c>{broker}</c> in its text is the broker's
/// address and <c>{login}</c> its <c>user=</c> and <c>secret=</c>. Dispose it to stop the pipeline.
/// </summary>
public sealed class MeepRun : IAsyncDisposable
{
    private Task _running = Task.CompletedTask;

    public ConcurrentQueue<(string Module, Message Message)> Received { get; } = new();

    public ConcurrentQueue<ErrorMessage> Unhandled { get; } = new();

    public ConcurrentQueue<string> Notices { get; } = new();

    public LoadResult Result { get; private set; } = new(null, []);

    public Pipeline Pipeline => Result.Pipeline!;

    public string Diagnostics => string.Join("\n", Result.Diagnostics);

    public IReadOnlyList<Message> At(string module) => [.. Received.Where(r => r.Module == module).Select(r => r.Message)];

    public string Errors => string.Join("\n", Received.Select(r => r.Message).OfType<ErrorMessage>().Concat(Unhandled).Select(e => e.Error));

    /// <summary>Loads and starts a pipeline; throws, saying why, if it doesn't load.</summary>
    public static async Task<MeepRun> StartAsync(string text)
    {
        var broker = await Broker.GetAsync();
        text = text.Replace("{broker}", broker.Address).Replace("{login}", $"user=\"{broker.User}\" secret=\"rabbit\"");
        var run = new MeepRun();
        var registry = new ModuleRegistry()
            .AddAssembly(CoreModules.Assembly)
            .AddPlugin("RabbitMQ", typeof(RabbitListen).Assembly)
            .Add("Sink", () => new Sink(run.Received));
        var options = new PipelineOptions
        {
            UnhandledError = run.Unhandled.Enqueue,
            Notice = run.Notices.Enqueue,
            Credential = Meep2.SDK.Security.PipelineCredential.Owner("a test built it"),
            SecretStore = _ => new TestVault(broker.Password),
        };
        run.Result = new PipelineLoader(registry).Load(MeeplangParser.Parse(new SourceFile("test.meep", text)), options);
        if (run.Result.Pipeline is not { } pipeline)
            throw new InvalidOperationException($"The pipeline didn't load:\n{run.Diagnostics}");
        run._running = pipeline.RunAsync();
        return run;
    }

    /// <summary>Waits until a condition on what's been received holds, or fails after a while.</summary>
    public async Task WaitUntilAsync(Func<MeepRun, bool> condition, TimeSpan? limit = null)
    {
        var deadline = DateTime.UtcNow + (limit ?? TimeSpan.FromSeconds(10));
        while (!condition(this))
        {
            if (DateTime.UtcNow > deadline)
                throw new TimeoutException($"Gave up waiting. Errors: {Errors}. Notices: {string.Join(" | ", Notices)}");
            await Task.Delay(25);
        }
    }

    /// <summary>Waits for a pipeline that finishes on its own.</summary>
    public async Task FinishAsync() => await _running.WaitAsync(TimeSpan.FromSeconds(30));

    /// <summary>Stops the pipeline and waits for it.</summary>
    public async ValueTask DisposeAsync()
    {
        if (Result.Pipeline is not { } pipeline)
            return;
        pipeline.Stop();
        await _running.WaitAsync(TimeSpan.FromSeconds(15));
        await pipeline.DisposeAsync();
    }
}
