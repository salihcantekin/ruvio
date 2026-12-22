using System.Net;
using System.Net.Sockets;
using Ruvio.Client;
using Xunit;

namespace Ruvio.Client.Tests;

public class OutageExecuteTests
{
    private static ValueTask<string> Fallback(Exception error, CancellationToken token) => ValueTask.FromResult("fallback");

    [Theory]
    [InlineData("LOADING replica catching up", true)]
    [InlineData("MASTERDOWN incomplete replica", true)]
    [InlineData("CLUSTERDOWN Hash slot not served", true)]
    [InlineData("TRYAGAIN the slot is moving", false)]
    [InlineData("READONLY This primary was replaced", false)]
    [InlineData("WRONGTYPE Operation against a key", false)]
    public async Task OnlyAnOutageReachesTheFallback(string reply, bool outage)
    {
        var options = new RuvioOutageOptions();
        var thrown = new RuvioException(reply, isServerReply: true);
        ValueTask<string> Call() => options.ExecuteAsync(_ => ValueTask.FromException<string>(thrown), Fallback);

        if (outage)
            Assert.Equal("fallback", await Call());
        else
            Assert.Same(thrown, await Assert.ThrowsAsync<RuvioException>(async () => await Call()));
    }

    [Fact]
    public async Task AnAnswerIsReturnedAndTheFallbackIsNotRun()
    {
        var options = new RuvioOutageOptions();

        int result = await options.ExecuteAsync(
            _ => ValueTask.FromResult(7),
            (_, _) => throw new InvalidOperationException("not an outage"));

        Assert.Equal(7, result);
    }

    [Fact]
    public async Task TheCallersCancellationIsNotAnOutage()
    {
        var options = new RuvioOutageOptions();
        using var source = new CancellationTokenSource();
        source.Cancel();

        await Assert.ThrowsAnyAsync<OperationCanceledException>(async () => await options.ExecuteAsync(
            token => ValueTask.FromException<string>(new OperationCanceledException(token)), Fallback, source.Token));
    }

    [Fact]
    public async Task AnOpenCircuitSkipsTheCallAndTellsTheFallback()
    {
        var options = new RuvioOutageOptions { CircuitBreaker = new RuvioCircuitBreakerOptions { FailureThreshold = 1 } };
        int calls = 0;
        var errors = new List<Exception>();

        for (int i = 0; i < 2; i++)
        {
            await options.ExecuteAsync(
                _ =>
                {
                    calls++;

                    return ValueTask.FromException(new SocketException());
                },
                (error, _) =>
                {
                    errors.Add(error);

                    return ValueTask.CompletedTask;
                });
        }

        Assert.Equal(1, calls);
        Assert.IsType<SocketException>(errors[0]);
        Assert.IsType<RuvioCircuitOpenException>(errors[1]);
    }

    [Fact]
    public async Task AServerThatDropsTheConnectionReachesTheFallback()
    {
        using var listener = new TcpListener(IPAddress.Loopback, 0);
        listener.Start();
        using var stop = new CancellationTokenSource(TimeSpan.FromSeconds(20));
        Task dropping = Task.Run(async () =>
        {
            while (true)
                (await listener.AcceptTcpClientAsync(stop.Token)).Dispose();
        });
        var options = new RuvioOutageOptions();

        string result = await options.ExecuteAsync(
            async token =>
            {
                await using RuvioConnection connection = await RuvioConnection.ConnectAsync(new RuvioClientOptions
                {
                    Host = "127.0.0.1",
                    Port = ((IPEndPoint)listener.LocalEndpoint).Port,
                    DiscoverCluster = false,
                }, token);
                IRuvioClient db = await connection.GetDefaultDatabaseAsync(token);

                return await db.GetStringAsync("key", token) ?? "";
            },
            Fallback,
            stop.Token);

        Assert.Equal("fallback", result);
        await stop.CancelAsync();
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => dropping);
    }

    [LiveFact]
    public async Task AWrongTypeReplyFromTheServerReachesTheCaller()
    {
        await using RuvioConnection connection = await LiveServer.ConnectAsync(database: 3, flush: false);
        IRuvioClient db = await connection.GetDefaultDatabaseAsync();
        const string key = "outage-execute:list";
        await db.DeleteAsync(key);
        await db.PushListRightAsync(key, "a");
        var options = new RuvioOutageOptions();

        RuvioException error = await Assert.ThrowsAsync<RuvioException>(async () => await options.ExecuteAsync(
            async token => await db.GetStringAsync(key, token) ?? "",
            Fallback));

        Assert.StartsWith("WRONGTYPE", error.Message);
        await db.DeleteAsync(key);
    }
}
