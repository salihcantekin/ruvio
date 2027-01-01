using System.Security.Authentication;
using Ruvio.Client;
using Xunit;

namespace Ruvio.Client.Tests;

/// <summary>
/// A test that needs the HTTP gateway <c>scripts/run_with_servers.sh</c> starts: <c>RUVIO_WS_URL</c>,
/// <c>RUVIO_WSS_URL</c> (trusted through <c>RUVIO_TLS_CA</c>) and <c>RUVIO_WS_PASSWORD</c>. Skipped when they are not set.
/// </summary>
public sealed class WebSocketFactAttribute : FactAttribute
{
    public WebSocketFactAttribute()
    {
        if (Environment.GetEnvironmentVariable("RUVIO_WS_URL") is null)
        {
            Skip = "RUVIO_WS_URL is not set";
        }
    }
}

/// <summary>The client over the gateway's WebSocket, against a live server.</summary>
public sealed class WebSocketLiveTests
{
    [WebSocketFact(Timeout = 30000)]
    public async Task Commands_pipelines_and_large_values_run_with_default_options()
    {
        await using RuvioConnection connection = await RuvioConnection.ConnectAsync(Options());
        RuvioClient db = await connection.GetDefaultDatabaseAsync();

        Assert.True(await db.SetAsync("ws:key", "value"));
        Assert.Equal("value", await db.GetStringAsync("ws:key"));

        IReadOnlyList<RespValue> replies = await db.ExecuteManyAsync(
            [["SET", "ws:a", "1"], ["INCR", "ws:a"], ["GET", "ws:a"]]);

        Assert.Equal("2", replies[2].AsString());

        string big = new('x', 300_000);

        Assert.True(await db.SetAsync("ws:big", big));
        Assert.Equal(big, await db.GetStringAsync("ws:big"));

        // A token that can be cancelled and no command timeout: the other read path.
        RuvioClientOptions unbounded = Options();

        unbounded.CommandTimeout = TimeSpan.Zero;

        await using RuvioConnection second = await RuvioConnection.ConnectAsync(unbounded);

        Assert.Equal(big, await (await second.GetDefaultDatabaseAsync()).GetStringAsync("ws:big"));
    }

    [WebSocketFact(Timeout = 30000)]
    public async Task A_transaction_runs_on_the_one_connection()
    {
        await using RuvioConnection connection = await RuvioConnection.ConnectAsync(Options());
        RuvioClient db = await connection.GetDefaultDatabaseAsync();

        await db.ExecuteAsync("DEL", "ws:tx");
        await db.BeginTransactionAsync();
        await db.ExecuteAsync("INCR", "ws:tx");
        await db.ExecuteAsync("INCR", "ws:tx");

        IReadOnlyList<RespValue> replies = await db.ExecuteTransactionAsync();

        Assert.Equal(2, replies[1].Integer);
    }

    [WebSocketFact(Timeout = 30000)]
    public async Task A_blocking_pop_takes_a_push_from_another_connection()
    {
        await using RuvioConnection waiting = await RuvioConnection.ConnectAsync(Options());
        await using RuvioConnection pushing = await RuvioConnection.ConnectAsync(Options());
        RuvioClient waiter = await waiting.GetDefaultDatabaseAsync();
        RuvioClient pusher = await pushing.GetDefaultDatabaseAsync();

        await pusher.ExecuteAsync("DEL", "ws:list");

        Task<RespValue> popped = waiter.ExecuteAsync("BLPOP", "ws:list", "10").AsTask();

        await pusher.ExecuteAsync("RPUSH", "ws:list", "item");

        RespValue reply = await popped.WaitAsync(TimeSpan.FromSeconds(10));

        Assert.Equal("item", reply.Items![1].AsString());
    }

    [WebSocketFact(Timeout = 30000)]
    public async Task A_subscriber_gets_messages()
    {
        await using RuvioConnection connection = await RuvioConnection.ConnectAsync(Options());
        RuvioClient db = await connection.GetDefaultDatabaseAsync();
        var got = new TaskCompletionSource<string>(TaskCreationOptions.RunContinuationsAsynchronously);

        await db.SubscribeAsync("ws-ch", message => got.TrySetResult(message.Payload));
        Assert.True(await db.PublishAsync("ws-ch", "hi") >= 1);
        Assert.Equal("hi", await got.Task.WaitAsync(TimeSpan.FromSeconds(5)));
    }

    [WebSocketFact(Timeout = 30000)]
    public async Task A_database_is_selected()
    {
        RuvioClientOptions options = Options();

        options.Database = 3;

        await using RuvioConnection connection = await RuvioConnection.ConnectAsync(options);
        RuvioClient three = await connection.GetDefaultDatabaseAsync();
        RuvioClient zero = await connection.GetDatabaseAsync(0);

        await zero.ExecuteAsync("DEL", "ws:db");
        await three.SetAsync("ws:db", "three");

        Assert.Null(await zero.GetStringAsync("ws:db"));
        Assert.Equal("three", await three.GetStringAsync("ws:db"));
    }

    [WebSocketFact(Timeout = 30000)]
    public async Task A_wrong_password_is_refused()
    {
        RuvioClientOptions options = Options();

        options.Password = "not-the-password";

        RuvioException refused = await Assert.ThrowsAsync<RuvioException>(() => RuvioConnection.ConnectAsync(options));

        Assert.True(refused.IsServerReply);
    }

    [WebSocketFact(Timeout = 30000)]
    public async Task A_killed_connection_is_opened_again()
    {
        await using RuvioConnection connection = await RuvioConnection.ConnectAsync(Options());
        await using RuvioConnection other = await RuvioConnection.ConnectAsync(Options());
        RuvioClient db = await connection.GetDefaultDatabaseAsync();
        long id = await db.GetClientIdAsync();

        Assert.Equal(1, await (await other.GetDefaultDatabaseAsync()).KillClientAsync(id));

        using var deadline = new CancellationTokenSource(TimeSpan.FromSeconds(10));
        long after = id;

        while (after == id)
        {
            try
            {
                after = await db.GetClientIdAsync(deadline.Token);
            }
            catch (RuvioException)
            {
                // The command that meets the drop fails; the next one connects again.
                await Task.Delay(20, deadline.Token);
            }
        }

        Assert.NotEqual(id, after);
    }

    [WebSocketFact(Timeout = 30000)]
    public async Task Wss_trusts_the_private_ca_and_refuses_without_it()
    {
        var secure = new Uri(Environment.GetEnvironmentVariable("RUVIO_WSS_URL")!);
        RuvioClientOptions options = Options(secure);

        options.Tls = new RuvioTlsOptions { TrustedCertificates = TlsServer.Ca() };

        await using (RuvioConnection connection = await RuvioConnection.ConnectAsync(options))
        {
            RuvioClient db = await connection.GetDefaultDatabaseAsync();
            string big = new('y', 300_000);

            await db.SetAsync("wss:big", big);
            Assert.Equal(big, await db.GetStringAsync("wss:big"));
        }

        await Assert.ThrowsAsync<AuthenticationException>(() => RuvioConnection.ConnectAsync(Options(secure)));

        options.Tls = new RuvioTlsOptions { TrustedCertificates = TlsServer.Ca(), ServerName = "elsewhere.example" };

        await Assert.ThrowsAsync<AuthenticationException>(() => RuvioConnection.ConnectAsync(options));

        options.Tls = new RuvioTlsOptions { TrustedCertificates = TlsServer.Ca(), ServerName = "localhost" };

        await using RuvioConnection named = await RuvioConnection.ConnectAsync(options);
    }

    private static RuvioClientOptions Options(Uri? url = null) => new()
    {
        WebSocketUrl = url ?? new Uri(Environment.GetEnvironmentVariable("RUVIO_WS_URL")!),
        Password = Environment.GetEnvironmentVariable("RUVIO_WS_PASSWORD"),
    };
}
