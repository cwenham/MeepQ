using System.Text;
using Meep2.Modules;
using Meep2.SDK.Messages;

namespace MeepQ;

/// <summary>What a Send publishes for a message: its bytes, and their media type if known.</summary>
/// <param name="Body">The bytes.</param>
/// <param name="ContentType">Their media type, or null if nobody said.</param>
public sealed record Payload(ReadOnlyMemory<byte> Body, string? ContentType)
{
    /// <summary>Plain UTF-8 text.</summary>
    public const string PlainText = "text/plain; charset=utf-8";

    /// <summary>JSON, as Meep writes it.</summary>
    public const string Json = "application/json; charset=utf-8";

    /// <summary>The most a body read from a stream may be, 16 MiB, as for Meep's own Sends.</summary>
    public const long Limit = 16 * 1024 * 1024;

    /// <summary>
    /// The payload for a message, as Meep's own Sends make one: <paramref name="text"/> if a Send's <c>text=</c> gave
    /// some; otherwise a body the message has (as an HTTP request or a delivery from a queue does); otherwise its JSON
    /// or its text. <paramref name="contentType"/>, from a Send's <c>content-type=</c>, overrides the media type.
    /// </summary>
    /// <exception cref="InvalidOperationException">A streamed body is larger than <see cref="Limit"/>.</exception>
    public static async ValueTask<Payload> ForAsync(Message message, string? text, string? contentType, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(message);
        if (text is not null)
            return new(Encoding.UTF8.GetBytes(text), contentType ?? PlainText);
        switch (message)
        {
            case IHasPayload own:
                return new(own.Payload, contentType ?? own.ContentType);
            case IHasBody body:
                return new(await BytesOfAsync(body, cancellationToken).ConfigureAwait(false), contentType ?? body.ContentType);
            case JsonMessage json:
                return new(Encoding.UTF8.GetBytes(json.Text), contentType ?? Json);
            default:
                return new(Encoding.UTF8.GetBytes(message.ToText()), contentType ?? PlainText);
        }
    }

    private static async Task<ReadOnlyMemory<byte>> BytesOfAsync(IHasBody body, CancellationToken cancellationToken)
    {
        await using var stream = body.OpenBody();
        using var copy = new MemoryStream();
        var buffer = new byte[81920];
        int read;
        while ((read = await stream.ReadAsync(buffer, cancellationToken).ConfigureAwait(false)) > 0)
        {
            if (copy.Length + read > Limit)
                throw new InvalidOperationException($"The message's body is larger than {Limit / (1024 * 1024)} MiB, the most a queue's Send will publish.");
            copy.Write(buffer, 0, read);
        }
        return copy.ToArray();
    }
}

/// <summary>
/// A message whose bytes are at hand without opening a stream, as a delivery from a queue's are, so publishing it again
/// needn't copy them.
/// </summary>
public interface IHasPayload
{
    /// <summary>The bytes.</summary>
    ReadOnlyMemory<byte> Payload { get; }

    /// <summary>Their media type, or null if the sender didn't say.</summary>
    string? ContentType { get; }
}
