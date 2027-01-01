using System.Net;
using System.Net.Sockets;
using System.Net.WebSockets;
using System.Runtime.CompilerServices;
using System.Runtime.ExceptionServices;
using System.Security.Authentication;

namespace Ruvio.Client;

/// <summary>A connection to one server through the HTTP gateway's WebSocket.</summary>
internal static class WebSocketTransport
{
    private const int MaxResponseHeaderKilobytes = 16;

    // The client's own frames keep an idle connection open: the runtime answers a ping only while a read is pending.
    private static readonly TimeSpan KeepAlive = TimeSpan.FromSeconds(30);

    /// <summary>
    /// Checks the options of a <see cref="RuvioClientOptions.WebSocketUrl"/> connection before anything is opened,
    /// takes credentials and the address from the URL and turns routing off. <paramref name="options"/> is the
    /// connection's own copy.
    /// </summary>
    public static void Prepare(RuvioClientOptions options)
    {
        Uri url = options.WebSocketUrl!;

        if (!url.IsAbsoluteUri || (url.Scheme != Uri.UriSchemeWs && url.Scheme != Uri.UriSchemeWss))
        {
            throw Refused("WebSocketUrl must be a ws:// or wss:// address.");
        }

        if (url.Fragment.Length > 0)
        {
            throw Refused("WebSocketUrl must not have a fragment.");
        }

        if (options.Seeds.Count > 0 || options.SentinelMaster is not null || options.ReadPolicy != ReadPolicy.Primary)
        {
            throw Refused("A WebSocket reaches one server: Seeds, SentinelMaster and ReadPolicy cannot be used with WebSocketUrl.");
        }

        if (options.Tls is not null && url.Scheme == Uri.UriSchemeWs)
        {
            throw Refused("Tls needs a wss:// WebSocketUrl.");
        }

        if (url.UserInfo.Length > 0)
        {
            string[] parts = url.UserInfo.Split(':', 2);

            if (parts[0].Length > 0)
            {
                options.Username ??= Uri.UnescapeDataString(parts[0]);
            }

            if (parts.Length > 1)
            {
                options.Password ??= Uri.UnescapeDataString(parts[1]);
            }
        }

        if (string.IsNullOrEmpty(options.Password))
        {
            throw Refused("A WebSocket connection needs a password.");
        }

        if (BearerToken(options).AsSpan().ContainsAnyExceptInRange('!', '~'))
        {
            throw Refused("The user name and password of a WebSocket connection may hold only visible ASCII characters, without spaces.");
        }

        options.Host = url.IdnHost;
        options.Port = url.Port;
        options.DiscoverCluster = false;
        options.FollowPrimary = false;
    }

    /// <summary>Opens the WebSocket: TCP, TLS for <c>wss://</c> and the upgrade, all under <paramref name="cancellationToken"/>.</summary>
    public static async Task<Stream> ConnectAsync(RuvioClientOptions options, CancellationToken cancellationToken)
    {
        Uri url = options.WebSocketUrl!;
        string path = (url.AbsolutePath == "/" ? "/ws" : url.AbsolutePath) + url.Query;
        var target = new Uri($"{url.Scheme}://{url.Authority}{path}");
        var handler = new SocketsHttpHandler
        {
            AllowAutoRedirect = false,
            UseCookies = false,
            MaxResponseHeadersLength = MaxResponseHeaderKilobytes,
        };
        var socket = new ClientWebSocket();

        if (options.Tls is { ServerName: null } tls)
        {
            handler.SslOptions = RuvioSocket.TlsAuthentication(options.Host, tls);
        }
        else if (options.Tls is { } named)
        {
            // The handler always asks for the certificate of the URL's host, so for another name TLS is done here
            // and the handler is given a ws:// address. A proxy cannot be used this way.
            target = new Uri($"ws://{url.Host}:{url.Port}{path}");
            socket.Options.SetRequestHeader("Host", url.Authority);
            handler.UseProxy = false;
            handler.ConnectCallback = (_, token) => ConnectTlsAsync(options.Host, options.Port, named, token);
        }

        using var invoker = new HttpMessageInvoker(handler);

        try
        {
            socket.Options.HttpVersion = HttpVersion.Version11;
            socket.Options.HttpVersionPolicy = HttpVersionPolicy.RequestVersionExact;
            socket.Options.CollectHttpResponseDetails = true;
            socket.Options.KeepAliveInterval = KeepAlive;
            socket.Options.SetRequestHeader("Authorization", "Bearer " + BearerToken(options));

            await socket.ConnectAsync(target, invoker, cancellationToken).ConfigureAwait(false);

            return new WebSocketStream(socket);
        }
        catch (Exception error)
        {
            int status = (int)socket.HttpStatusCode;

            socket.Dispose();
            cancellationToken.ThrowIfCancellationRequested();

            if (status == (int)HttpStatusCode.Unauthorized)
            {
                throw new RuvioException("the WebSocket gateway refused the user name or password (HTTP 401)", isServerReply: true, error);
            }

            if (status is not (0 or (int)HttpStatusCode.SwitchingProtocols))
            {
                throw new IOException($"the WebSocket upgrade was answered with HTTP status {status}", error);
            }

            // The same types a TCP or TLS connect throws.
            for (Exception? cause = error.InnerException; cause is not null; cause = cause.InnerException)
            {
                if (cause is SocketException or AuthenticationException)
                {
                    ExceptionDispatchInfo.Throw(cause);
                }
            }

            throw new IOException(error.Message, error);
        }
    }

    private static async ValueTask<Stream> ConnectTlsAsync(string host, int port, RuvioTlsOptions tls, CancellationToken cancellationToken)
    {
        var tcp = new TcpClient { NoDelay = true };

        try
        {
            await tcp.ConnectAsync(host, port, cancellationToken).ConfigureAwait(false);

            return await RuvioSocket.AuthenticateAsync(tcp, host, tls, cancellationToken).ConfigureAwait(false);
        }
        catch
        {
            tcp.Dispose();
            throw;
        }
    }

    private static string BearerToken(RuvioClientOptions options)
    {
        string password = options.Password!;

        if (!string.IsNullOrEmpty(options.Username))
        {
            return options.Username + ":" + password;
        }

        // The gateway splits a token at its first colon into user and password.
        return password.Contains(':') ? "default:" + password : password;
    }

    private static ArgumentException Refused(string message) => new(message, "options");
}

/// <summary>
/// The bytes of a <see cref="ClientWebSocket"/> as a stream: each write is one binary message, and reads ignore
/// message boundaries. One read and one write may run at once. The runtime aborts a WebSocket whose pending
/// receive is cancelled, so a cancellable read receives into a buffer of its own and leaves the receive running
/// for the next read.
/// </summary>
internal sealed class WebSocketStream(ClientWebSocket socket) : Stream
{
    private static readonly TimeSpan CloseWait = TimeSpan.FromSeconds(1);

    private byte[]? _held;
    private int _start;
    private int _end;
    private Task<ValueWebSocketReceiveResult>? _receiving;
    private bool _ended;
    private int _closed;

    public override bool CanRead => true;

    public override bool CanWrite => true;

    public override bool CanSeek => false;

    public override long Length => throw new NotSupportedException();

    public override long Position
    {
        get => throw new NotSupportedException();
        set => throw new NotSupportedException();
    }

    [AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder<>))]
    public override async ValueTask<int> ReadAsync(Memory<byte> buffer, CancellationToken cancellationToken = default)
    {
        while (true)
        {
            if (_start < _end)
            {
                int copied = Math.Min(buffer.Length, _end - _start);

                _held.AsMemory(_start, copied).CopyTo(buffer);
                _start += copied;

                return copied;
            }

            if (_ended)
            {
                return 0;
            }

            try
            {
                if (_receiving is null && !cancellationToken.CanBeCanceled)
                {
                    ValueWebSocketReceiveResult direct = await socket.ReceiveAsync(buffer, CancellationToken.None).ConfigureAwait(false);

                    Check(direct);

                    if (!_ended && direct.Count > 0)
                    {
                        return direct.Count;
                    }

                    continue;
                }

                _held ??= new byte[16 * 1024];
                _receiving ??= socket.ReceiveAsync(_held.AsMemory(), CancellationToken.None).AsTask();

                ValueWebSocketReceiveResult result = await _receiving.WaitAsync(cancellationToken).ConfigureAwait(false);

                _receiving = null;
                Check(result);
                _start = 0;
                _end = _ended ? 0 : result.Count;
            }
            catch (Exception error) when (IsBrokenSocket(error, cancellationToken))
            {
                throw new IOException(error.Message, error);
            }
        }
    }

    public override async ValueTask WriteAsync(ReadOnlyMemory<byte> buffer, CancellationToken cancellationToken = default)
    {
        try
        {
            await socket.SendAsync(buffer, WebSocketMessageType.Binary, endOfMessage: true, cancellationToken).ConfigureAwait(false);
        }
        catch (Exception error) when (IsBrokenSocket(error, cancellationToken))
        {
            throw new IOException(error.Message, error);
        }
    }

    public override Task<int> ReadAsync(byte[] buffer, int offset, int count, CancellationToken cancellationToken) =>
        ReadAsync(buffer.AsMemory(offset, count), cancellationToken).AsTask();

    public override Task WriteAsync(byte[] buffer, int offset, int count, CancellationToken cancellationToken) =>
        WriteAsync(buffer.AsMemory(offset, count), cancellationToken).AsTask();

    public override int Read(byte[] buffer, int offset, int count) => throw new NotSupportedException();

    public override void Write(byte[] buffer, int offset, int count) => throw new NotSupportedException();

    public override void Flush()
    {
    }

    public override Task FlushAsync(CancellationToken cancellationToken) => Task.CompletedTask;

    public override long Seek(long offset, SeekOrigin origin) => throw new NotSupportedException();

    public override void SetLength(long value) => throw new NotSupportedException();

    // Sends a close frame when it can, without waiting for it, then drops the connection.
    protected override void Dispose(bool disposing)
    {
        if (disposing && Interlocked.Exchange(ref _closed, 1) == 0)
        {
            if (socket.State is WebSocketState.Open or WebSocketState.CloseReceived)
            {
                _ = CloseAsync();
            }
            else
            {
                socket.Dispose();
            }
        }

        base.Dispose(disposing);
    }

    private async Task CloseAsync()
    {
        try
        {
            await socket.CloseOutputAsync(WebSocketCloseStatus.NormalClosure, null, CancellationToken.None)
                .WaitAsync(CloseWait)
                .ConfigureAwait(false);
        }
        catch (Exception)
        {
            // Best effort: the connection is dropped either way.
        }
        finally
        {
            socket.Dispose();
        }
    }

    private void Check(ValueWebSocketReceiveResult result)
    {
        if (result.MessageType == WebSocketMessageType.Text)
        {
            socket.Abort();

            throw new IOException("the WebSocket server sent a text message");
        }

        _ended = result.MessageType == WebSocketMessageType.Close;
    }

    // An aborted socket reports a cancellation nobody asked for.
    private static bool IsBrokenSocket(Exception error, CancellationToken cancellationToken) =>
        error is WebSocketException
        || (error is OperationCanceledException && !cancellationToken.IsCancellationRequested);
}
