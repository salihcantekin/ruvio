// SPDX-License-Identifier: MIT
package io.github.salihcantekin.ruvio.internal;

import io.github.salihcantekin.ruvio.RuvioServerException;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.lang.invoke.MethodHandles;
import java.lang.invoke.VarHandle;
import java.net.Socket;
import java.net.SocketTimeoutException;
import java.net.URI;
import java.net.URISyntaxException;
import java.net.URLDecoder;
import java.nio.ByteOrder;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.security.SecureRandom;
import java.util.Arrays;
import java.util.Base64;
import java.util.Locale;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Future;
import java.util.concurrent.SynchronousQueue;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.ReentrantLock;

/**
 * RESP bytes inside WebSocket binary messages: {@link #input} hands out the payload bytes of the incoming frames and
 * {@link #output} sends each {@code write} as one masked frame. Message boundaries carry no meaning.
 *
 * <p>Internal: not part of the supported API.
 */
public final class WsTransport {
    private static final int BUFFER = 16 * 1024;
    /** Payload bytes masked and written at once; a multiple of 8, so the mask stays in phase across pieces. */
    private static final int CHUNK = 16 * 1024;
    private static final int MAX_HEADER = 16 * 1024;
    private static final int MAX_ERROR_BODY = 8 * 1024;
    private static final int CLOSE_WAIT_MS = 100;
    private static final int CONTINUATION = 0;
    private static final int BINARY = 2;
    private static final int CLOSE = 8;
    private static final int PING = 9;
    private static final int PONG = 10;
    private static final VarHandle LONGS = MethodHandles.byteArrayViewVarHandle(long[].class, ByteOrder.LITTLE_ENDIAN);
    private static final SecureRandom RANDOM = new SecureRandom();
    /** Writes pongs and close frames, so that neither the reader thread nor {@code close()} waits on the socket. */
    private static final ExecutorService CONTROL = new ThreadPoolExecutor(0, Integer.MAX_VALUE, 30, TimeUnit.SECONDS,
            new SynchronousQueue<>(), r -> {
                Thread t = new Thread(r, "ruvio-websocket");
                t.setDaemon(true);
                return t;
            });

    /** A parsed {@code ws://} or {@code wss://} address. */
    public static final class Url {
        /** Whether the scheme is {@code wss}. */
        public final boolean secure;
        /** The host, without the brackets of an IPv6 literal. */
        public final String host;
        /** The port. */
        public final int port;
        /** The request target: the path, {@code /ws} when none was given, and the query. */
        public final String target;
        /** The user name of the URL, decoded, or null. */
        public final String username;
        /** The password of the URL, decoded, or null. */
        public final String password;

        private Url(boolean secure, String host, int port, String target, String username, String password) {
            this.secure = secure;
            this.host = host;
            this.port = port;
            this.target = target;
            this.username = username;
            this.password = password;
        }

        private String hostHeader() {
            String h = host.indexOf(':') >= 0 ? "[" + host + "]" : host;
            return port == (secure ? 443 : 80) ? h : h + ":" + port;
        }

        /** The address without credentials. */
        @Override
        public String toString() {
            return (secure ? "wss://" : "ws://") + hostHeader() + target;
        }
    }

    /**
     * Parses {@code ws://[user:password@]host[:port][/path]} or {@code wss://...}. The messages of the exception never
     * repeat the text, which may hold a password.
     *
     * @param text the address
     * @return the parsed address
     * @throws IllegalArgumentException when it is not such an address
     */
    public static Url parse(String text) {
        if (text == null) {
            throw new IllegalArgumentException("the WebSocket URL is null");
        }
        URI uri;
        try {
            uri = new URI(text);
        } catch (URISyntaxException e) {
            throw new IllegalArgumentException("the WebSocket URL is not a valid URI: " + e.getReason());
        }
        String scheme = uri.getScheme() == null ? "" : uri.getScheme().toLowerCase(Locale.ROOT);
        boolean secure = scheme.equals("wss");
        if (!secure && !scheme.equals("ws")) {
            throw new IllegalArgumentException("the WebSocket URL must start with ws:// or wss://");
        }
        if (uri.getRawFragment() != null) {
            throw new IllegalArgumentException("the WebSocket URL must not have a fragment");
        }
        // Split by hand: URI gives no host for names with an underscore.
        String authority = uri.getRawAuthority();
        if (authority == null) {
            throw new IllegalArgumentException("the WebSocket URL has no host");
        }
        String username = null;
        String password = null;
        int at = authority.lastIndexOf('@');
        if (at >= 0) {
            String info = authority.substring(0, at);
            int colon = info.indexOf(':');
            username = decode(colon < 0 ? info : info.substring(0, colon));
            password = colon < 0 ? null : decode(info.substring(colon + 1));
            username = username.isEmpty() ? null : username;
        }
        String hostPort = authority.substring(at + 1);
        int end = hostPort.startsWith("[") ? hostPort.indexOf(']') + 1 : hostPort.indexOf(':');
        end = end < 0 ? hostPort.length() : end;
        String host = hostPort.substring(0, end);
        if (host.startsWith("[")) {
            host = host.substring(1, host.length() - 1);
        }
        if (host.isEmpty()) {
            throw new IllegalArgumentException("the WebSocket URL has no host");
        }
        int port = secure ? 443 : 80;
        String rest = hostPort.substring(end);
        if (!rest.isEmpty() && !rest.equals(":")) {
            port = -1;
            if (rest.matches(":[0-9]{1,5}")) {
                port = Integer.parseInt(rest.substring(1));
            }
            if (port < 1 || port > 65535) {
                throw new IllegalArgumentException("the WebSocket URL has a bad port");
            }
        }
        String path = uri.getRawPath();
        if (path == null || path.isEmpty() || path.equals("/")) {
            path = "/ws";
        }
        String target = uri.getRawQuery() == null ? path : path + "?" + uri.getRawQuery();
        if (!visible(target) || !visible(host)) {
            throw new IllegalArgumentException("the WebSocket URL must percent-encode characters outside ASCII");
        }
        return new Url(secure, host, port, target, username, password);
    }

    private static String decode(String s) {
        return URLDecoder.decode(s.replace("+", "%2B"), StandardCharsets.UTF_8);
    }

    private static boolean visible(String s) {
        for (int i = 0; i < s.length(); i++) {
            char c = s.charAt(i);
            if (c < 0x21 || c > 0x7e) {
                return false;
            }
        }
        return true;
    }

    /**
     * The bearer token of the upgrade request.
     *
     * @param username the user name, or null
     * @param password the password
     * @return {@code user:password}, or the password alone ({@code default:password} when it holds a colon)
     * @throws IllegalArgumentException when there is no password or a character cannot go into a header
     */
    public static String token(String username, String password) {
        if (password == null || password.isEmpty()) {
            throw new IllegalArgumentException("a WebSocket connection needs a password");
        }
        String token = password;
        if (username != null && !username.isEmpty()) {
            token = username + ":" + password;
        } else if (password.indexOf(':') >= 0) {
            token = "default:" + password;
        }
        if (!visible(token)) {
            throw new IllegalArgumentException(
                    "the user name and password of a WebSocket connection must be visible ASCII without spaces");
        }
        return token;
    }

    private final Socket socket;
    private final InputStream source;
    private final OutputStream sink;
    /** The payload bytes of the incoming frames; one reader thread. */
    final InputStream input = new Input();
    /** Each write goes out as one binary frame. */
    final OutputStream output = new Output();

    // reader thread
    private final byte[] in = new byte[BUFFER];
    private int pos;
    private int end;
    private long payload;
    private boolean fragmented;

    // guarded by writeLock
    private final ReentrantLock writeLock = new ReentrantLock();
    private final byte[] out = new byte[14 + CHUNK];
    private boolean closeSent;
    private final AtomicReference<byte[]> pong = new AtomicReference<>();

    WsTransport(Socket socket, InputStream source, OutputStream sink) {
        this.socket = socket;
        this.source = source;
        this.sink = sink;
    }

    /**
     * Sends the upgrade request and reads the answer.
     *
     * @param socket the connected (TLS) socket
     * @param url the address
     * @param token the bearer token
     * @param deadline the {@link System#nanoTime} by which the answer must be in, or 0 for none
     * @return the transport, ready for frames
     * @throws RuvioServerException when the gateway refuses the credentials (401)
     * @throws IOException on any other failure
     */
    static WsTransport upgrade(Socket socket, Url url, String token, long deadline) throws IOException {
        WsTransport t = new WsTransport(socket, socket.getInputStream(), socket.getOutputStream());
        byte[] nonce = new byte[16];
        RANDOM.nextBytes(nonce);
        String key = Base64.getEncoder().encodeToString(nonce);
        String request = "GET " + url.target + " HTTP/1.1\r\nHost: " + url.hostHeader()
                + "\r\nConnection: Upgrade\r\nUpgrade: websocket\r\nSec-WebSocket-Version: 13\r\nSec-WebSocket-Key: " + key
                + "\r\nAuthorization: Bearer " + token + "\r\n\r\n";
        t.sink.write(request.getBytes(StandardCharsets.US_ASCII));
        t.sink.flush();
        t.readResponse(key, deadline);
        socket.setSoTimeout(0);
        return t;
    }

    /** The milliseconds left until {@code deadline}; 0 (no limit) for no deadline. */
    static int remaining(long deadline) throws SocketTimeoutException {
        if (deadline == 0) {
            return 0;
        }
        long ms = (deadline - System.nanoTime()) / 1_000_000;
        if (ms <= 0) {
            throw new SocketTimeoutException("connect timed out");
        }
        return (int) Math.min(ms, Integer.MAX_VALUE);
    }

    private void readResponse(String key, long deadline) throws IOException {
        byte[] head = new byte[MAX_HEADER];
        int length = 0;
        int body = -1;
        while (body < 0) {
            if (length == head.length) {
                throw new IOException("the answer to the WebSocket upgrade has a header over " + MAX_HEADER + " bytes");
            }
            socket.setSoTimeout(remaining(deadline));
            int n = source.read(head, length, head.length - length);
            if (n < 0) {
                throw new IOException("the server closed the connection during the WebSocket upgrade");
            }
            for (int i = Math.max(0, length - 3); i + 4 <= length + n; i++) {
                if (head[i] == '\r' && head[i + 1] == '\n' && head[i + 2] == '\r' && head[i + 3] == '\n') {
                    body = i + 4;
                    break;
                }
            }
            length += n;
        }
        String[] lines = new String(head, 0, body, StandardCharsets.ISO_8859_1).split("\r\n");
        String[] status = lines[0].split(" ", 3);
        if (status.length < 2 || !status[0].startsWith("HTTP/1.")) {
            throw new IOException("the server did not answer the WebSocket upgrade with HTTP");
        }
        if (!status[1].equals("101")) {
            String error = errorOf(Arrays.copyOfRange(head, body, length), lines, deadline);
            if (status[1].equals("401")) {
                throw new RuvioServerException(error == null ? "WRONGPASS the gateway refused the credentials" : error);
            }
            throw new IOException("WebSocket upgrade refused with HTTP status " + status[1]
                    + (error == null ? "" : ": " + error));
        }
        if (!hasToken(lines, "upgrade", "websocket") || !hasToken(lines, "connection", "upgrade")
                || !acceptOf(key).equals(header(lines, "sec-websocket-accept"))) {
            throw new IOException("the server's answer is not a valid WebSocket upgrade");
        }
        // What came after the header already belongs to the first frame.
        int rest = length - body;
        System.arraycopy(head, body, in, 0, rest);
        end = rest;
    }

    static String acceptOf(String key) {
        try {
            MessageDigest sha1 = MessageDigest.getInstance("SHA-1");
            sha1.update((key + "258EAFA5-E914-47DA-95CA-C5AB0DC85B11").getBytes(StandardCharsets.US_ASCII));
            return Base64.getEncoder().encodeToString(sha1.digest());
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException("no SHA-1", e);
        }
    }

    private static String header(String[] lines, String name) {
        for (int i = 1; i < lines.length; i++) {
            int colon = lines[i].indexOf(':');
            if (colon == name.length() && lines[i].regionMatches(true, 0, name, 0, colon)) {
                return lines[i].substring(colon + 1).trim();
            }
        }
        return null;
    }

    private static boolean hasToken(String[] lines, String name, String token) {
        String value = header(lines, name);
        if (value != null) {
            for (String part : value.split(",")) {
                if (part.trim().equalsIgnoreCase(token)) {
                    return true;
                }
            }
        }
        return false;
    }

    /** The {@code error} field of the JSON body, or null. Reads at most {@link #MAX_ERROR_BODY} bytes. */
    private String errorOf(byte[] start, String[] lines, long deadline) {
        int expected = MAX_ERROR_BODY;
        String declared = header(lines, "content-length");
        if (declared != null && declared.matches("[0-9]{1,9}")) {
            expected = Math.min(expected, Integer.parseInt(declared));
        }
        byte[] body = Arrays.copyOf(start, MAX_ERROR_BODY);
        int length = Math.min(start.length, MAX_ERROR_BODY);
        try {
            String error = jsonError(new String(body, 0, length, StandardCharsets.UTF_8));
            while (error == null && length < expected) {
                socket.setSoTimeout(remaining(deadline));
                int n = source.read(body, length, expected - length);
                if (n < 0) {
                    break;
                }
                length += n;
                error = jsonError(new String(body, 0, length, StandardCharsets.UTF_8));
            }
            return error;
        } catch (IOException e) {
            return null; // the status alone is reported
        }
    }

    static String jsonError(String body) {
        int at = body.indexOf("\"error\"");
        if (at < 0) {
            return null;
        }
        int i = at + 7;
        while (i < body.length() && (body.charAt(i) == ':' || Character.isWhitespace(body.charAt(i)))) {
            i++;
        }
        if (i >= body.length() || body.charAt(i) != '"') {
            return null;
        }
        StringBuilder text = new StringBuilder();
        for (i++; i < body.length(); i++) {
            char c = body.charAt(i);
            if (c == '"') {
                return text.toString();
            }
            if (c == '\\') {
                if (++i >= body.length()) {
                    break;
                }
                c = body.charAt(i);
                if (c == 'u' && body.length() > i + 4 && body.substring(i + 1, i + 5).matches("[0-9a-fA-F]{4}")) {
                    c = (char) Integer.parseInt(body.substring(i + 1, i + 5), 16);
                    i += 4;
                } else if (c == 'n' || c == 'r' || c == 't') {
                    c = ' ';
                }
            }
            text.append(c);
        }
        return null;
    }

    // ---- incoming frames ------------------------------------------------------------------

    private int fill() throws IOException {
        if (pos == end) {
            pos = 0;
            end = 0;
        } else if (in.length - end < 256) {
            System.arraycopy(in, pos, in, 0, end - pos);
            end -= pos;
            pos = 0;
        }
        int n = source.read(in, end, in.length - end);
        if (n > 0) {
            end += n;
        }
        return n;
    }

    /** Never blocks once it has a byte to return; -1 for a close frame or the end of the stream. */
    private int receive(byte[] into, int off, int len) throws IOException {
        int done = 0;
        while (done < len) {
            int have = end - pos;
            if (payload > 0) {
                if (have > 0) {
                    int n = (int) Math.min(Math.min(have, len - done), payload);
                    System.arraycopy(in, pos, into, off + done, n);
                    pos += n;
                    payload -= n;
                    done += n;
                    continue;
                }
                if (done > 0) {
                    break;
                }
                int want = (int) Math.min(len, payload);
                if (want >= BUFFER / 4) {
                    int n = source.read(into, off, want);
                    if (n > 0) {
                        payload -= n;
                    }
                    return n;
                }
            } else if (have >= 2) {
                int first = in[pos] & 0xff;
                int second = in[pos + 1] & 0xff;
                int opcode = first & 0x0f;
                boolean last = (first & 0x80) != 0;
                int shortLength = second & 0x7f;
                String wrong = null;
                if ((first & 0x70) != 0) {
                    wrong = "reserved bits are set";
                } else if ((second & 0x80) != 0) {
                    wrong = "a server frame is masked";
                } else if (opcode >= CLOSE) {
                    if (opcode > PONG || !last || shortLength > 125) {
                        wrong = "bad control frame";
                    }
                } else if (opcode != (fragmented ? CONTINUATION : BINARY)) {
                    wrong = "unexpected frame with opcode " + opcode;
                }
                int header = shortLength == 126 ? 4 : shortLength == 127 ? 10 : 2;
                long length = shortLength;
                if (wrong == null && have >= header && shortLength >= 126) {
                    length = 0;
                    for (int i = 2; i < header; i++) {
                        length = length << 8 | (in[pos + i] & 0xff);
                    }
                    if (length < 0) {
                        wrong = "bad frame length";
                    }
                }
                if (wrong != null) {
                    if (done > 0) {
                        break; // what came before it is delivered first
                    }
                    throw new IOException("websocket protocol error: " + wrong);
                }
                // A control frame is handled once it is here as a whole.
                if (have >= header && (opcode < CLOSE || have >= header + length)) {
                    if (opcode == CLOSE) {
                        return done > 0 ? done : -1;
                    }
                    pos += header;
                    if (opcode < CLOSE) {
                        fragmented = !last;
                        payload = length;
                    } else {
                        if (opcode == PING) {
                            answer(Arrays.copyOfRange(in, pos, pos + (int) length));
                        }
                        pos += (int) length;
                    }
                    continue;
                }
            }
            if (done > 0) {
                break;
            }
            if (fill() < 0) {
                return -1;
            }
        }
        return done;
    }

    private final class Input extends InputStream {
        @Override
        public int read(byte[] b, int off, int len) throws IOException {
            return receive(b, off, len);
        }

        @Override
        public int read() throws IOException {
            byte[] one = new byte[1];
            return receive(one, 0, 1) < 0 ? -1 : one[0] & 0xff;
        }
    }

    // ---- outgoing frames ------------------------------------------------------------------

    /** Writes one final, masked frame. The caller holds {@link #writeLock}; {@code data} is not changed. */
    private void frame(int opcode, byte[] data, int off, int len) throws IOException {
        byte[] b = out;
        b[0] = (byte) (0x80 | opcode);
        int h = 2;
        if (len < 126) {
            b[1] = (byte) (0x80 | len);
        } else if (len < 65536) {
            b[1] = (byte) (0x80 | 126);
            b[2] = (byte) (len >>> 8);
            b[3] = (byte) len;
            h = 4;
        } else {
            b[1] = (byte) (0x80 | 127);
            LONGS.set(b, 2, Long.reverseBytes((long) len));
            h = 10;
        }
        int mask = RANDOM.nextInt();
        long wide = (mask & 0xffffffffL) | ((long) mask << 32);
        for (int i = 0; i < 4; i++) {
            b[h++] = (byte) (mask >>> (8 * i));
        }
        int sent = 0;
        do {
            int n = Math.min(len - sent, CHUNK);
            int i = 0;
            for (; i + 8 <= n; i += 8) {
                LONGS.set(b, h + i, (long) LONGS.get(data, off + sent + i) ^ wide);
            }
            for (; i < n; i++) {
                b[h + i] = (byte) (data[off + sent + i] ^ (mask >>> (8 * (i & 3))));
            }
            sink.write(b, 0, h + n);
            sent += n;
            h = 0;
        } while (sent < len);
        sink.flush();
    }

    /** Sends the pong off the reader thread; only the newest ping needs an answer. */
    private void answer(byte[] ping) {
        if (pong.getAndSet(ping) != null) {
            return;
        }
        CONTROL.execute(() -> {
            writeLock.lock();
            try {
                byte[] p = pong.getAndSet(null);
                if (p != null && !closeSent) {
                    frame(PONG, p, 0, p.length);
                }
            } catch (IOException ignored) {
                // the reader or writer meets the same failure
            } finally {
                writeLock.unlock();
            }
        });
    }

    /**
     * Sends a close frame if no write is under way, waiting at most {@value #CLOSE_WAIT_MS} ms for it; the caller
     * closes the socket next, which ends a write that is still stuck.
     */
    void sendClose() {
        Future<?> sent = CONTROL.submit(() -> {
            if (writeLock.tryLock()) {
                try {
                    if (!closeSent) {
                        closeSent = true;
                        frame(CLOSE, new byte[] {3, (byte) 0xe8}, 0, 2); // 1000, normal
                    }
                } catch (IOException ignored) {
                    // closing anyway
                } finally {
                    writeLock.unlock();
                }
            }
        });
        try {
            sent.get(CLOSE_WAIT_MS, TimeUnit.MILLISECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        } catch (ExecutionException | TimeoutException ignored) {
            // closing anyway
        }
    }

    private final class Output extends OutputStream {
        @Override
        public void write(byte[] b, int off, int len) throws IOException {
            writeLock.lock();
            try {
                frame(BINARY, b, off, len);
            } finally {
                writeLock.unlock();
            }
        }

        @Override
        public void write(int b) throws IOException {
            write(new byte[] {(byte) b}, 0, 1);
        }
    }
}
