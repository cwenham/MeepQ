namespace MeepQ.RabbitMQ;

/// <summary>
/// A broker's address as a pipeline writes it: <c>amqp://host</c>, <c>amqps://host:5671/vhost</c>, perhaps with a user
/// name (<c>amqp://orders@host</c>) but never a password, which comes from Meep's secrets (<c>secret=</c>).
/// </summary>
/// <param name="Secure">Whether it's <c>amqps://</c>, over TLS.</param>
/// <param name="Host">The host name or address.</param>
/// <param name="Port">The port: as written, or 5672 for amqp:// and 5671 for amqps://.</param>
/// <param name="VirtualHost">The virtual host: <c>/</c> unless the path names another.</param>
/// <param name="User">The user name written in the address, or null.</param>
internal sealed record RabbitAddress(bool Secure, string Host, int Port, string VirtualHost, string? User)
{
    /// <summary>Whether text is an address this plugin takes, and if not, why.</summary>
    public static bool TryParse(string? text, out RabbitAddress? address, out string why)
    {
        address = null;
        why = "";
        if (string.IsNullOrWhiteSpace(text) || !Uri.TryCreate(text, UriKind.Absolute, out var uri))
        {
            why = $"needs an amqp:// or amqps:// address, not {text}";
            return false;
        }
        var secure = uri.Scheme.Equals("amqps", StringComparison.OrdinalIgnoreCase);
        if (!secure && !uri.Scheme.Equals("amqp", StringComparison.OrdinalIgnoreCase))
        {
            why = $"needs an amqp:// or amqps:// address, not {text}";
            return false;
        }
        if (uri.UserInfo.Contains(':', StringComparison.Ordinal))
        {
            why = "takes no password in its address, where anyone reading the pipeline would see it: keep it in Meep's secrets and name it with secret=";
            return false;
        }
        if (uri.Host.Length == 0)
        {
            why = $"needs a host in {text}";
            return false;
        }
        var path = Uri.UnescapeDataString(uri.AbsolutePath.TrimStart('/'));
        address = new RabbitAddress(
            secure,
            uri.Host,
            uri.IsDefaultPort || uri.Port <= 0 ? (secure ? 5671 : 5672) : uri.Port,
            path.Length == 0 ? "/" : path,
            uri.UserInfo.Length == 0 ? null : Uri.UnescapeDataString(uri.UserInfo));
        return true;
    }

    /// <summary>The address as a pipeline would write it, without the user: <c>amqp://host:5672/vhost</c>.</summary>
    public override string ToString() =>
        $"{(Secure ? "amqps" : "amqp")}://{Host}:{Port}/{(VirtualHost == "/" ? "" : Uri.EscapeDataString(VirtualHost))}";
}
