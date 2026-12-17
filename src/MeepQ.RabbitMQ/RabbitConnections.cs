using Meep2.SDK.Messages;
using Meep2.SDK.Modules;
using Meep2.SDK.Secrets;
using RabbitMQ.Client;

namespace MeepQ.RabbitMQ;

/// <summary>Who a module connects to a broker as: the address, the user, and the secret holding the password.</summary>
/// <param name="Address">The broker.</param>
/// <param name="User">The user name: <c>user=</c>, else the address's, else <c>guest</c>.</param>
/// <param name="Secret">The name of the secret in Meep's vault holding the password, or null for <c>guest</c>'s own.</param>
internal sealed record RabbitLogin(RabbitAddress Address, string User, string? Secret)
{
    /// <summary>The login for a module's parameters.</summary>
    public static RabbitLogin For(RabbitAddress address, string? user, string? secret) =>
        new(address, user ?? address.User ?? "guest", secret);

    /// <summary>Why this login can't connect, or null if it can: only <c>guest</c> may go without a secret.</summary>
    public string? WhyNot() =>
        Secret is null && User != "guest"
            ? $"needs secret= to name the secret holding {User}'s password (meep secrets set NAME)"
            : null;

    /// <summary>Tells logins apart, without any password.</summary>
    public string Key => $"{Address}|{User}|{Secret}";

    /// <summary>"meep@amqp://host:5672/".</summary>
    public override string ToString() => $"{User}@{Address}";
}

/// <summary>
/// The connections the RabbitMQ modules of one pipeline share, one for each login, as RabbitMQ prefers a few connections
/// with many channels to many connections. Each module takes a <see cref="Use"/> and disposes it when done; the last to
/// go closes the connection. Kept in the pipeline's <see cref="ModuleContext.Shared"/>.
/// </summary>
internal sealed class RabbitConnections
{
    private const string SharedKey = "RabbitMQ.connections";

    private readonly Dictionary<string, Entry> _entries = new(StringComparer.Ordinal);

    internal sealed class Entry(Task<IConnection> opening)
    {
        public Task<IConnection> Opening { get; } = opening;

        public int Users { get; set; }
    }

    /// <summary>The pipeline's connections.</summary>
    public static RabbitConnections For(ModuleContext context) =>
        (RabbitConnections)context.Shared.GetOrAdd(SharedKey, _ => new RabbitConnections());

    /// <summary>
    /// A connection for the login, opened now or shared with another module that opened it. Reads the password from
    /// Meep's secrets for <paramref name="message"/>, or for the pipeline itself when it's null, as a Listen's is.
    /// </summary>
    /// <exception cref="InvalidOperationException">The login needs a secret it hasn't got.</exception>
    public async Task<Use> OpenAsync(RabbitLogin login, ModuleContext context, Message? message, CancellationToken cancellationToken)
    {
        if (login.WhyNot() is { } why)
            throw new InvalidOperationException($"RabbitMQ at {login.Address} {why}.");

        Entry entry;
        lock (_entries)
        {
            if (!_entries.TryGetValue(login.Key, out entry!))
                _entries[login.Key] = entry = new Entry(ConnectAsync(login, context, message, cancellationToken));
            entry.Users++;
        }
        try
        {
            return new Use(this, login.Key, entry, await entry.Opening.ConfigureAwait(false));
        }
        catch
        {
            // A connection that couldn't be opened isn't kept, so the next try opens a new one.
            Release(login.Key, entry);
            throw;
        }
    }

    private void Release(string key, Entry entry)
    {
        bool last;
        lock (_entries)
        {
            last = --entry.Users == 0;
            if (last && _entries.TryGetValue(key, out var current) && ReferenceEquals(current, entry))
                _entries.Remove(key);
        }
        if (last && entry.Opening.IsCompletedSuccessfully)
            _ = CloseAsync(entry.Opening.Result);
    }

    private static async Task CloseAsync(IConnection connection)
    {
        try
        {
            await connection.CloseAsync(TimeSpan.FromSeconds(5)).ConfigureAwait(false);
        }
        catch (Exception)
        {
            // It's going anyway: a broker that has gone can't be told.
        }
        await connection.DisposeAsync().ConfigureAwait(false);
    }

    private static async Task<IConnection> ConnectAsync(RabbitLogin login, ModuleContext context, Message? message, CancellationToken cancellationToken)
    {
        var address = login.Address;
        var factory = new ConnectionFactory
        {
            HostName = address.Host,
            Port = address.Port,
            VirtualHost = address.VirtualHost,
            UserName = login.User,
            AutomaticRecoveryEnabled = true,
            TopologyRecoveryEnabled = true,
            NetworkRecoveryInterval = TimeSpan.FromSeconds(5),
            ClientProvidedName = $"Meep pipeline {context.PipelineName}",
        };
        if (address.Secure)
            factory.Ssl = new SslOption { Enabled = true, ServerName = address.Host };
        if (login.Secret is { } name)
        {
            using var secret = await context.ReadSecretAsync(new SecretName(name), message, writtenInFull: true, cancellationToken).ConfigureAwait(false);
            factory.Password = secret.Text;
        }
        else
        {
            factory.Password = "guest";
        }
        return await factory.CreateConnectionAsync(cancellationToken).ConfigureAwait(false);
    }

    /// <summary>A module's use of a shared connection. Dispose it when the module is done.</summary>
    public sealed class Use : IDisposable
    {
        private readonly RabbitConnections _owner;
        private readonly string _key;
        private readonly Entry _entry;
        private int _disposed;

        internal Use(RabbitConnections owner, string key, Entry entry, IConnection connection)
        {
            _owner = owner;
            _key = key;
            _entry = entry;
            Connection = connection;
        }

        /// <summary>The connection.</summary>
        public IConnection Connection { get; }

        /// <summary>Lets go of the connection, closing it if no other module uses it.</summary>
        public void Dispose()
        {
            if (Interlocked.Exchange(ref _disposed, 1) == 0)
                _owner.Release(_key, _entry);
        }
    }
}
