using Xunit;

namespace Ruvio.Client.Tests;

public sealed class StreamCancellationTests
{
    private const int Db = 11;

    [LiveFact(Timeout = 30000)]
    public async Task StreamAddAndDeleteTakeACancellationToken()
    {
        await using RuvioConnection connection = await LiveServer.ConnectAsync(Db);
        RuvioClient client = await connection.GetDefaultDatabaseAsync();
        IRuvioClient db = client;
        using var live = new CancellationTokenSource(TimeSpan.FromSeconds(10));

        string first = await client.AddStreamEntryAsync("ct", "*", [("a", "1")], live.Token);
        await db.AddStreamEntryAsync("ct", "*", 10, [("a", "2")], live.Token);
        await db.AddStreamEntryAsync("ct", "*", StreamTrim.MaxLen(10), [("a", "3")], live.Token);
        await db.AddStreamEntryAsync("ct", TimeSpan.FromMinutes(1), "*", [("a", "4")], live.Token);
        Assert.Equal(4, await db.GetStreamLengthAsync("ct", live.Token));
        Assert.Equal(1, await db.DeleteStreamEntriesAsync("ct", [first], live.Token));

        using var cancelled = new CancellationTokenSource();
        await cancelled.CancelAsync();
        await Assert.ThrowsAnyAsync<OperationCanceledException>(async () => await db.AddStreamEntryAsync("ct", "*", [("a", "5")], cancelled.Token));
        await Assert.ThrowsAnyAsync<OperationCanceledException>(async () => await db.DeleteStreamEntriesAsync("ct", [first], cancelled.Token));
    }
}
