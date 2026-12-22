namespace Ruvio.Client;

/// <summary>
/// The <c>XADD</c> and <c>XDEL</c> commands of the overloads that take a cancellation token, shared by
/// <see cref="RuvioClient"/> and the default members of <see cref="IRuvioClient"/>.
/// </summary>
internal static class StreamCommands
{
    internal static RespCommand Add(string key, string id, IReadOnlyList<(string Field, string Value)> fields)
        => Entry(["XADD", key], id, fields);

    internal static RespCommand Add(string key, string id, long maxLength, IReadOnlyList<(string Field, string Value)> fields)
        => Entry(["XADD", key, "MAXLEN", RespRead.Number(maxLength)], id, fields);

    internal static RespCommand Add(string key, string id, StreamTrim trim, IReadOnlyList<(string Field, string Value)> fields)
    {
        string threshold = trim.Strategy == StreamTrimStrategy.MinId
            ? trim.Id ?? throw new ArgumentException("A MINID trim needs an id.", nameof(trim))
            : RespRead.Number(trim.Length);

        return Entry(["XADD", key, Keywords.Word(trim.Strategy), Keywords.Word(trim.Mode), threshold], id, fields);
    }

    internal static RespCommand Add(string key, TimeSpan ttl, string id, IReadOnlyList<(string Field, string Value)> fields)
    {
        (string word, long value) = RespRead.CreateTtl(ttl, nameof(ttl));

        return Entry(["XADD", key, word, RespRead.Number(value)], id, fields);
    }

    internal static RespCommand Delete(string key, IReadOnlyList<string> ids)
    {
        ArgumentNullException.ThrowIfNull(ids);

        return new RespCommand(["XDEL", key, .. ids]);
    }

    private static RespCommand Entry(List<string> parts, string id, IReadOnlyList<(string Field, string Value)> fields)
    {
        ArgumentNullException.ThrowIfNull(fields);
        parts.Add(id);

        foreach ((string field, string value) in fields)
        {
            parts.Add(field);
            parts.Add(value);
        }

        return new RespCommand(parts);
    }
}
