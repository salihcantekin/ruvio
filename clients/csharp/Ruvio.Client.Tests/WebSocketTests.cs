using System.Net;
using System.Net.Sockets;
using System.Net.WebSockets;
using System.Security.Cryptography;
using System.Text;
using Ruvio.Client;
using Xunit;

namespace Ruvio.Client.Tests;

/// <summary><see cref="RuvioClientOptions.WebSocketUrl"/> against a scripted gateway on a free port.</summary>
public sealed class WebSocketTests
{
    private const string Ping = "*1\r\n$4\r\nPING\r\n";

    [Fact(Timeout = 30000)]
    public async Task The_upgrade_asks_for_ws_with_a_bearer_token_and_sends_no_auth()
    {
        using var gateway = new Gateway();
        Task<Session> accepted = gateway.AcceptAsync();

        await using RuvioConnection connection = await RuvioConnection.ConnectAsync(new RuvioClientOptions
        {
            WebSocketUrl = new Uri($"ws://:pa%3Ass@127.0.0.1:{gateway.Port}"),
        });
        using Session session = await accepted;
        RuvioClient db = await connection.GetDefaultDatabaseAsync();
        ValueTask<string> ping = db.PingAsync();

        await session.ExpectAsync(Ping);
        await session.SendAsync("+PONG\r\n");

        Assert.Equal("PONG", await ping);
        Assert.StartsWith("GET /ws HTTP/1.1\r\n", session.Request);
        Assert.Contains($"\r\nHost: 127.0.0.1:{gateway.Port}\r\n", session.Request);
        Assert.Contains("\r\nAuthorization: Bearer default:pa:ss\r\n", session.Request);
        Assert.Equal("127.0.0.1", db.Host);
        Assert.Equal(gateway.Port, db.Port);
    }

    [Fact(Timeout = 30000)]
    public async Task Explicit_credentials_win_over_the_url_and_a_path_is_kept()
    {
        using var gateway = new Gateway();
        Task<Session> accepted = gateway.AcceptAsync();

        await using RuvioConnection connection = await RuvioConnection.ConnectAsync(new RuvioClientOptions
        {
            WebSocketUrl = new Uri($"ws://ignored:ignored@127.0.0.1:{gateway.Port}/edge/ws?a=1"),
            Username = "app",
            Password = "secret",
        });
        using Session session = await accepted;

        Assert.StartsWith("GET /edge/ws?a=1 HTTP/1.1\r\n", session.Request);
        Assert.Contains("\r\nAuthorization: Bearer app:secret\r\n", session.Request);
    }

    [Fact(Timeout = 30000)]
    public async Task A_reply_may_span_messages()
    {
        using var gateway = new Gateway();
        Task<Session> accepted = gateway.AcceptAsync();

        await using RuvioConnection connection = await RuvioConnection.ConnectAsync(Options(gateway));
        using Session session = await accepted;
        RuvioClient db = await connection.GetDefaultDatabaseAsync();
        ValueTask<string> ping = db.PingAsync();

        await session.ExpectAsync(Ping);

        foreach (string piece in (string[])["+", "", "PO", "NG\r", "\n"])
        {
            await session.SendAsync(piece);
        }

        Assert.Equal("PONG", await ping);
    }

    [Fact(Timeout = 30000)]
    public async Task A_cancelled_read_keeps_the_socket_and_dispose_sends_a_close()
    {
        using var gateway = new Gateway();
        Task<Session> accepted = gateway.AcceptAsync();
        var client = new ClientWebSocket();
        using var deadline = new CancellationTokenSource(TestDeadlines.Bound);

        await client.ConnectAsync(new Uri($"ws://127.0.0.1:{gateway.Port}/ws"), deadline.Token);

        using Session session = await accepted;
        var stream = new WebSocketStream(client);
        var buffer = new byte[16];
        using var cancel = new CancellationTokenSource();
        ValueTask<int> pending = stream.ReadAsync(buffer, cancel.Token);

        await cancel.CancelAsync();
        await Assert.ThrowsAnyAsync<OperationCanceledException>(async () => await pending);
        await session.SendAsync("+PONG\r\n");

        // The receive that was left running delivers, in pieces when the buffer is small.
        Assert.Equal(3, await stream.ReadAsync(buffer.AsMemory(0, 3), deadline.Token));
        Assert.Equal(4, await stream.ReadAsync(buffer.AsMemory(3), deadline.Token));
        Assert.Equal("+PONG\r\n", Encoding.UTF8.GetString(buffer, 0, 7));

        stream.Dispose();
        await session.ExpectCloseAsync();
    }

    [Theory(Timeout = 30000)]
    [InlineData(WebSocketMessageType.Close)]
    [InlineData(WebSocketMessageType.Text)]
    public async Task A_close_or_a_text_message_breaks_the_connection(WebSocketMessageType type)
    {
        using var gateway = new Gateway();
        Task<Session> accepted = gateway.AcceptAsync();
        RuvioClientOptions options = Options(gateway);

        options.Reconnect = false;

        await using RuvioConnection connection = await RuvioConnection.ConnectAsync(options);
        using Session session = await accepted;
        RuvioClient db = await connection.GetDefaultDatabaseAsync();
        ValueTask<string> ping = db.PingAsync();

        await session.ExpectAsync(Ping);

        if (type == WebSocketMessageType.Close)
        {
            await session.CloseAsync();
        }
        else
        {
            await session.SendAsync("+PONG\r\n", WebSocketMessageType.Text);
        }

        RuvioException failure = await Assert.ThrowsAsync<RuvioException>(async () => await ping);

        Assert.False(failure.IsServerReply);
    }

    [Fact(Timeout = 30000)]
    public async Task A_401_is_a_refused_login()
    {
        using var gateway = new Gateway();
        Task answered = gateway.RefuseAsync("401 Unauthorized");

        RuvioException refused = await Assert.ThrowsAsync<RuvioException>(() => RuvioConnection.ConnectAsync(Options(gateway)));

        await answered;
        Assert.True(refused.IsServerReply);
        Assert.Contains("401", refused.Message);
        Assert.DoesNotContain("secret", refused.Message);
    }

    [Theory(Timeout = 30000)]
    [InlineData("503 Service Unavailable", "503")]
    [InlineData("302 Found\r\nLocation: /elsewhere", "302")]
    public async Task Another_status_is_a_connection_error(string status, string code)
    {
        using var gateway = new Gateway();
        Task answered = gateway.RefuseAsync(status);

        IOException failure = await Assert.ThrowsAsync<IOException>(() => RuvioConnection.ConnectAsync(Options(gateway)));

        await answered;
        Assert.Contains(code, failure.Message);
    }

    [Fact(Timeout = 30000)]
    public async Task A_server_that_cannot_be_reached_is_a_socket_error()
    {
        var listener = new TcpListener(IPAddress.Loopback, 0);

        listener.Start();

        int port = ((IPEndPoint)listener.LocalEndpoint).Port;
        using Socket? held = ClosedPort.Stop(listener);

        await Assert.ThrowsAnyAsync<SocketException>(() => RuvioConnection.ConnectAsync(new RuvioClientOptions
        {
            WebSocketUrl = new Uri($"ws://127.0.0.1:{port}"),
            Password = "secret",
        }));
    }

    [Fact(Timeout = 30000)]
    public async Task The_connect_timeout_covers_the_upgrade()
    {
        using var gateway = new Gateway();
        RuvioClientOptions options = Options(gateway);

        options.ConnectTimeout = TimeSpan.FromMilliseconds(500);

        // Nothing accepts: the request is sent and never answered.
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => RuvioConnection.ConnectAsync(options));
    }

    [Theory]
    [InlineData("http://localhost", "secret")]
    [InlineData("redis://localhost", "secret")]
    [InlineData("/ws", "secret")]
    [InlineData("ws://localhost/ws#part", "secret")]
    [InlineData("ws://localhost", null)]
    [InlineData("ws://user@localhost", null)]
    [InlineData("ws://localhost", "with space")]
    [InlineData("ws://localhost", "line\r\nbreak")]
    [InlineData("ws://:caf%C3%A9@localhost", null)]
    public async Task An_unusable_address_or_credential_is_refused_before_connecting(string url, string? password)
    {
        var options = new RuvioClientOptions { WebSocketUrl = new Uri(url, UriKind.RelativeOrAbsolute), Password = password };

        ArgumentException refused = await Assert.ThrowsAsync<ArgumentException>(() => RuvioConnection.ConnectAsync(options));

        if (password is not null)
        {
            Assert.DoesNotContain(password, refused.Message);
        }
    }

    [Fact]
    public async Task Options_that_need_more_than_one_server_are_refused()
    {
        Action<RuvioClientOptions>[] settings =
        [
            o => o.Seeds = ["127.0.0.1:1"],
            o => o.SentinelMaster = "main",
            o => o.ReadPolicy = ReadPolicy.PreferReplica,
            o => o.Tls = new RuvioTlsOptions(),
        ];

        foreach (Action<RuvioClientOptions> set in settings)
        {
            var options = new RuvioClientOptions { WebSocketUrl = new Uri("ws://127.0.0.1:1"), Password = "secret" };

            set(options);
            await Assert.ThrowsAsync<ArgumentException>(() => RuvioConnection.ConnectAsync(options));
        }
    }

    private static RuvioClientOptions Options(Gateway gateway) => new()
    {
        WebSocketUrl = new Uri($"ws://127.0.0.1:{gateway.Port}"),
        Password = "secret",
    };

    private sealed class Gateway : IDisposable
    {
        private readonly TcpListener _listener = new(IPAddress.Loopback, 0);

        public Gateway() => _listener.Start();

        public int Port => ((IPEndPoint)_listener.LocalEndpoint).Port;

        public async Task<Session> AcceptAsync()
        {
            TcpClient tcp = await TestDeadlines.AcceptAsync(_listener);
            string request = await ReadRequestAsync(tcp.GetStream());
            string key = request.Split("\r\n").Single(line => line.StartsWith("Sec-WebSocket-Key:", StringComparison.Ordinal))[18..].Trim();
            string accept = Convert.ToBase64String(SHA1.HashData(Encoding.ASCII.GetBytes(key + "258EAFA5-E914-47DA-95CA-C5AB0DC85B11")));

            await tcp.GetStream().WriteAsync(Encoding.ASCII.GetBytes(
                $"HTTP/1.1 101 Switching Protocols\r\nConnection: Upgrade\r\nUpgrade: websocket\r\nSec-WebSocket-Accept: {accept}\r\n\r\n"));

            return new Session(tcp, request);
        }

        public async Task RefuseAsync(string status)
        {
            using TcpClient tcp = await TestDeadlines.AcceptAsync(_listener);

            await ReadRequestAsync(tcp.GetStream());
            await tcp.GetStream().WriteAsync(Encoding.ASCII.GetBytes($"HTTP/1.1 {status}\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"));
        }

        private static async Task<string> ReadRequestAsync(NetworkStream stream)
        {
            var request = new StringBuilder();
            var next = new byte[1];

            while (!request.ToString().EndsWith("\r\n\r\n", StringComparison.Ordinal))
            {
                await TestDeadlines.ReadExactlyAsync(stream, next);
                request.Append((char)next[0]);
            }

            return request.ToString();
        }

        public void Dispose() => _listener.Stop();
    }

    private sealed class Session(TcpClient tcp, string request) : IDisposable
    {
        private readonly WebSocket _socket = WebSocket.CreateFromStream(tcp.GetStream(), new WebSocketCreationOptions { IsServer = true });

        public string Request => request;

        public async Task ExpectAsync(string bytes)
        {
            using var deadline = new CancellationTokenSource(TestDeadlines.Bound);
            var got = new byte[bytes.Length];

            for (int filled = 0; filled < got.Length;)
            {
                ValueWebSocketReceiveResult result = await _socket.ReceiveAsync(got.AsMemory(filled), deadline.Token);

                Assert.Equal(WebSocketMessageType.Binary, result.MessageType);
                filled += result.Count;
            }

            Assert.Equal(bytes, Encoding.UTF8.GetString(got));
        }

        public async Task ExpectCloseAsync()
        {
            using var deadline = new CancellationTokenSource(TestDeadlines.Bound);
            ValueWebSocketReceiveResult result = await _socket.ReceiveAsync(new byte[16].AsMemory(), deadline.Token);

            Assert.Equal(WebSocketMessageType.Close, result.MessageType);
        }

        public async Task SendAsync(string bytes, WebSocketMessageType type = WebSocketMessageType.Binary)
        {
            using var deadline = new CancellationTokenSource(TestDeadlines.Bound);

            await _socket.SendAsync(Encoding.UTF8.GetBytes(bytes), type, endOfMessage: true, deadline.Token);
        }

        public async Task CloseAsync()
        {
            using var deadline = new CancellationTokenSource(TestDeadlines.Bound);

            await _socket.CloseOutputAsync(WebSocketCloseStatus.EndpointUnavailable, null, deadline.Token);
        }

        public void Dispose()
        {
            _socket.Dispose();
            tcp.Dispose();
        }
    }
}
