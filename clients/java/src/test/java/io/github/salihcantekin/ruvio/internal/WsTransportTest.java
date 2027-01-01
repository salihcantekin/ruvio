// SPDX-License-Identifier: MIT
package io.github.salihcantekin.ruvio.internal;

import static org.junit.jupiter.api.Assertions.*;

import io.github.salihcantekin.ruvio.ReadPolicy;
import io.github.salihcantekin.ruvio.RuvioClient;
import io.github.salihcantekin.ruvio.RuvioConnectionException;
import io.github.salihcantekin.ruvio.RuvioOptions;
import io.github.salihcantekin.ruvio.RuvioServerException;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.function.Function;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/** The WebSocket framing and upgrade, without a server. */
@Timeout(value = 60, unit = TimeUnit.SECONDS)
class WsTransportTest {
    /** Returns the bytes in two pieces, cut at {@code split}. */
    private static final class Split extends InputStream {
        private final byte[] data;
        private final int split;
        private int at;

        Split(byte[] data, int split) {
            this.data = data;
            this.split = split;
        }

        @Override
        public int read(byte[] b, int off, int len) {
            if (at == data.length) {
                return -1;
            }
            int n = Math.min(len, (at < split ? split : data.length) - at);
            System.arraycopy(data, at, b, off, n);
            at += n;
            return n;
        }

        @Override
        public int read() {
            throw new UnsupportedOperationException();
        }
    }

    private static byte[] serverFrame(int first, byte[] payload) {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        out.write(first);
        int n = payload.length;
        if (n < 126) {
            out.write(n);
        } else if (n < 65536) {
            out.write(126);
            out.write(n >>> 8);
            out.write(n);
        } else {
            out.write(127);
            for (int shift = 56; shift >= 0; shift -= 8) {
                out.write((int) ((long) n >>> shift));
            }
        }
        out.writeBytes(payload);
        return out.toByteArray();
    }

    private static byte[] join(byte[]... parts) {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        for (byte[] p : parts) {
            out.writeBytes(p);
        }
        return out.toByteArray();
    }

    private static byte[] bytes(String s) {
        return s.getBytes(StandardCharsets.UTF_8);
    }

    private static byte[] pattern(int n) {
        byte[] b = new byte[n];
        for (int i = 0; i < n; i++) {
            b[i] = (byte) (i * 31);
        }
        return b;
    }

    /** A client frame as the server sees it: opcode and unmasked payload. */
    private record Frame(int first, byte[] payload) {
    }

    private static Frame clientFrame(InputStream in) throws IOException {
        DataInputStream data = new DataInputStream(in);
        int first = data.read();
        if (first < 0) {
            return null;
        }
        int second = data.readUnsignedByte();
        assertTrue((second & 0x80) != 0, "client frames are masked");
        long length = second & 0x7f;
        if (length == 126) {
            length = data.readUnsignedShort();
        } else if (length == 127) {
            length = data.readLong();
        }
        byte[] mask = new byte[4];
        data.readFully(mask);
        byte[] payload = new byte[(int) length];
        data.readFully(payload);
        for (int i = 0; i < payload.length; i++) {
            payload[i] ^= mask[i % 4];
        }
        return new Frame(first, payload);
    }

    private static byte[] readAll(InputStream in, int step) throws IOException {
        ByteArrayOutputStream got = new ByteArrayOutputStream();
        byte[] buf = new byte[step];
        int n;
        while ((n = in.read(buf, 0, buf.length)) >= 0) {
            assertTrue(n > 0);
            got.write(buf, 0, n);
        }
        return got.toByteArray();
    }

    private static InputStream decoder(byte[] wire, int split) {
        return new WsTransport(null, new Split(wire, split), new ByteArrayOutputStream()).input;
    }

    @Test
    void framesAreDecodedAtEverySplit() throws IOException {
        byte[] long126 = pattern(126);
        byte[] long300 = pattern(300);
        byte[] wire = join(serverFrame(0x02, bytes("first ")), serverFrame(0x8a, bytes("pong")), serverFrame(0x80, bytes("second ")),
                serverFrame(0x82, new byte[0]), serverFrame(0x82, long126), serverFrame(0x02, long300), serverFrame(0x8a, new byte[125]),
                serverFrame(0x80, bytes("end")), serverFrame(0x88, new byte[] {3, -24}), bytes("ignored"));
        byte[] expected = join(bytes("first second "), long126, long300, bytes("end"));
        for (int split = 0; split <= wire.length; split++) {
            assertArrayEquals(expected, readAll(decoder(wire, split), 4096), "split " + split);
        }
        assertArrayEquals(expected, readAll(decoder(wire, 7), 1));
    }

    @Test
    void largeFramesAreStreamed() throws IOException {
        for (int n : new int[] {125, 126, 65535, 65536, 300_000}) {
            byte[] payload = pattern(n);
            byte[] wire = serverFrame(0x82, payload);
            InputStream in = decoder(wire, Math.min(1000, wire.length));
            byte[] buf = new byte[64 * 1024];
            int first = in.read(buf, 0, buf.length);
            assertTrue(first > 0 && first <= 1000, "the first part is handed on before the frame ends");
            assertArrayEquals(payload, join(Arrays.copyOf(buf, first), readAll(in, buf.length)), "length " + n);
        }
    }

    @Test
    void badFramesAreRefused() {
        byte[] negative = {(byte) 0x82, 127, -1, -1, -1, -1, -1, -1, -1, -1};
        byte[][] wrong = {
            {(byte) 0x82, (byte) 0x81, 0, 0, 0, 0, 'x'}, // masked
            serverFrame(0x81, bytes("text")),
            serverFrame(0xc2, bytes("x")), // reserved bit
            serverFrame(0x80, bytes("x")), // continues nothing
            serverFrame(0x09, bytes("x")), // fragmented ping
            serverFrame(0x89, new byte[126]),
            serverFrame(0x83, bytes("x")),
            join(serverFrame(0x02, bytes("x")), serverFrame(0x82, bytes("x"))),
            negative,
        };
        for (byte[] wire : wrong) {
            IOException e = assertThrows(IOException.class, () -> readAll(decoder(wire, 1), 64));
            assertTrue(e.getMessage().startsWith("websocket protocol error"), e.getMessage());
        }
    }

    @Test
    void eachWriteIsOneMaskedFrameAndTheInputIsUntouched() throws IOException {
        for (int n : new int[] {0, 1, 7, 125, 126, 16_384, 16_385, 65_535, 65_536, 100_003}) {
            byte[] data = pattern(n + 3);
            byte[] copy = data.clone();
            ByteArrayOutputStream sent = new ByteArrayOutputStream();
            new WsTransport(null, InputStream.nullInputStream(), sent).output.write(data, 3, n);
            ByteArrayInputStream wire = new ByteArrayInputStream(sent.toByteArray());
            Frame f = clientFrame(wire);
            assertEquals(0x82, f.first());
            assertArrayEquals(Arrays.copyOfRange(data, 3, n + 3), f.payload(), "length " + n);
            assertEquals(-1, wire.read(), "one frame");
            assertArrayEquals(copy, data);
        }
    }

    @Test
    void urlsAreParsed() {
        WsTransport.Url u = WsTransport.parse("ws://example.com");
        assertEquals("example.com:80 /ws", u.host + ":" + u.port + " " + u.target);
        assertEquals("ws://example.com/ws", u.toString());
        u = WsTransport.parse("WSS://us%40er:p%3Aa+ss@[::1]:8443/a/b?x=1");
        assertTrue(u.secure);
        assertEquals("::1:8443 /a/b?x=1", u.host + ":" + u.port + " " + u.target);
        assertEquals("us@er", u.username);
        assertEquals("p:a+ss", u.password);
        assertEquals("wss://[::1]:8443/a/b?x=1", u.toString());
        u = WsTransport.parse("wss://:secret@my_host/");
        assertEquals("my_host:443 /ws", u.host + ":" + u.port + " " + u.target);
        assertNull(u.username);
        assertEquals("secret", u.password);
        for (String bad : new String[] {"redis://h", "http://h", "h:80", "ws://", "ws:///ws", "ws://h/#f", "ws://h:0",
            "ws://h:70000", "ws://h:x", "ws://:pa ss@h"}) {
            IllegalArgumentException e = assertThrows(IllegalArgumentException.class, () -> WsTransport.parse(bad), bad);
            assertFalse(e.getMessage().contains("pa ss"), e.getMessage());
        }
    }

    @Test
    void tokensFollowTheCredentials() {
        assertEquals("secret", WsTransport.token(null, "secret"));
        assertEquals("ada:secret", WsTransport.token("ada", "secret"));
        assertEquals("default:a:b", WsTransport.token(null, "a:b"));
        for (String bad : new String[] {null, "", "a b", "a\r\nX: y", "caf\u00e9"}) {
            IllegalArgumentException e = assertThrows(IllegalArgumentException.class, () -> WsTransport.token(null, bad));
            assertFalse(e.getMessage().contains("caf"), e.getMessage());
        }
    }

    @Test
    void optionsThatDoNotGoWithAWebSocketAreRefused() {
        RuvioOptions o = RuvioOptions.builder().webSocketUrl("ws://u:fromurl@gw:9/x").password("explicit").build();
        assertEquals("gw:9 u explicit ws://gw:9/x", o.host + ":" + o.port + " " + o.username + " " + o.password + " " + o.webSocketUrl);
        assertEquals(o.webSocketUrl, o.toBuilder().build().webSocketUrl);
        List<RuvioOptions.Builder> wrong = List.of(ws().cluster(true), ws().seeds("a:1"), ws().sentinelMaster("m"),
                ws().readPolicy(ReadPolicy.PREFER_REPLICA), ws().tls(), ws().tlsServerName("x"),
                RuvioOptions.builder().webSocketUrl("ws://gw"), ws().password("has space"));
        for (RuvioOptions.Builder b : wrong) {
            assertThrows(IllegalArgumentException.class, b::build);
        }
    }

    private static RuvioOptions.Builder ws() {
        return RuvioOptions.builder().webSocketUrl("ws://gw").password("p");
    }

    /** One connection of a scripted gateway: reads the upgrade request, then runs {@code script}. */
    private interface Script {
        void run(InputStream in, OutputStream out) throws Exception;
    }

    private static final class Gateway implements AutoCloseable {
        final ServerSocket server = new ServerSocket(0, 5, InetAddress.getByName("127.0.0.1"));
        final CompletableFuture<String> request = new CompletableFuture<>();
        final CompletableFuture<Void> done = new CompletableFuture<>();

        Gateway(Function<String, String> answer, Script script) throws IOException {
            Thread t = new Thread(() -> {
                try (Socket s = server.accept()) {
                    s.setSoTimeout(30_000);
                    InputStream in = s.getInputStream();
                    StringBuilder head = new StringBuilder();
                    while (head.indexOf("\r\n\r\n") < 0) {
                        int c = in.read();
                        if (c < 0) {
                            throw new IOException("no request");
                        }
                        head.append((char) c);
                    }
                    request.complete(head.toString());
                    String key = head.toString().replaceAll("(?s).*Sec-WebSocket-Key: ([^\r]*).*", "$1");
                    OutputStream out = s.getOutputStream();
                    out.write(bytes(answer.apply(WsTransport.acceptOf(key))));
                    script.run(in, out);
                    done.complete(null);
                } catch (Throwable e) {
                    done.completeExceptionally(e);
                }
            });
            t.setDaemon(true);
            t.start();
        }

        RuvioOptions.Builder options() {
            return RuvioOptions.builder().webSocketUrl("ws://127.0.0.1:" + server.getLocalPort()).password("secret")
                    .connectTimeoutMillis(10_000).commandTimeoutMillis(10_000);
        }

        @Override
        public void close() throws IOException {
            server.close();
        }
    }

    private static String switching(String accept) {
        return "HTTP/1.1 101 Switching Protocols\r\nconnection: Upgrade\r\nupgrade: websocket\r\nsec-websocket-accept: " + accept
                + "\r\n\r\n";
    }

    @Test
    void theUpgradeLogsInAndPingsAreAnsweredAndCloseIsSent() throws Exception {
        List<Frame> frames = new ArrayList<>();
        CompletableFuture<Void> ponged = new CompletableFuture<>();
        try (Gateway gateway = new Gateway(WsTransportTest::switching, (in, out) -> {
            frames.add(clientFrame(in)); // PING
            // A reply cut by a ping, in two fragments.
            out.write(join(serverFrame(0x02, bytes("+PO")), serverFrame(0x89, bytes("are you there")), serverFrame(0x80, bytes("NG\r\n"))));
            frames.add(clientFrame(in)); // pong
            ponged.complete(null);
            frames.add(clientFrame(in)); // close
        })) {
            try (RuvioClient<String, String> c = RuvioClient.connect(gateway.options().build())) {
                assertEquals("PONG", c.ping());
                ponged.get(10, TimeUnit.SECONDS);
            }
            gateway.done.get(10, TimeUnit.SECONDS);
            String request = gateway.request.join();
            assertTrue(request.startsWith("GET /ws HTTP/1.1\r\nHost: 127.0.0.1:" + gateway.server.getLocalPort() + "\r\n"), request);
            assertTrue(request.contains("\r\nAuthorization: Bearer secret\r\n"), request);
        }
        assertEquals("*1\r\n$4\r\nPING\r\n", new String(frames.get(0).payload(), StandardCharsets.UTF_8), "no AUTH is sent");
        assertEquals(0x8a, frames.get(1).first());
        assertEquals("are you there", new String(frames.get(1).payload(), StandardCharsets.UTF_8));
        assertEquals(0x88, frames.get(2).first());
        assertArrayEquals(new byte[] {3, -24}, frames.get(2).payload());
    }

    @Test
    void aCloseFrameBreaksTheConnection() throws Exception {
        try (Gateway gateway = new Gateway(WsTransportTest::switching, (in, out) -> {
            clientFrame(in);
            out.write(serverFrame(0x88, new byte[] {3, -23}));
            clientFrame(in);
        }); RuvioClient<String, String> c = RuvioClient.connect(gateway.options().build())) {
            RuvioConnectionException e = assertThrows(RuvioConnectionException.class, c::ping);
            assertTrue(e.getMessage().contains("closed by server"), e.getMessage());
        }
    }

    private static RuntimeException refusal(Function<String, String> answer) throws IOException {
        try (Gateway gateway = new Gateway(answer, (in, out) -> { })) {
            return assertThrows(RuntimeException.class, () -> RuvioClient.connect(gateway.options().build()));
        }
    }

    @Test
    void refusedUpgradesSayWhy() throws IOException {
        String body = "{\"error\":\"WRONGPASS invalid \\\"user\\\"\"}";
        RuntimeException e = refusal(a -> "HTTP/1.1 401 Unauthorized\r\ncontent-length: " + body.length() + "\r\n\r\n" + body);
        assertEquals(RuvioServerException.class, e.getClass());
        assertEquals("WRONGPASS invalid \"user\"", e.getMessage());

        e = refusal(a -> "HTTP/1.1 503 Service Unavailable\r\n\r\n{\"error\":\"ERR too many WebSockets\"}");
        assertTrue(e instanceof RuvioConnectionException, e.toString());
        assertTrue(e.getMessage().contains("503: ERR too many WebSockets"), e.getMessage());

        e = refusal(a -> switching("bm90IGl0"));
        assertTrue(e.getMessage().contains("not a valid WebSocket upgrade"), e.getMessage());

        e = refusal(a -> "HTTP/1.1 200 OK\r\nx: " + "a".repeat(20_000) + "\r\n\r\n");
        assertTrue(e.getMessage().contains("header over"), e.getMessage());
    }

    @Test
    void theConnectTimeoutCoversTheUpgrade() throws IOException {
        try (ServerSocket silent = new ServerSocket(0, 5, InetAddress.getByName("127.0.0.1"))) {
            RuvioOptions o = RuvioOptions.builder().webSocketUrl("ws://127.0.0.1:" + silent.getLocalPort()).password("p")
                    .connectTimeoutMillis(300).build();
            RuvioConnectionException e = assertThrows(RuvioConnectionException.class, () -> RuvioClient.connect(o));
            assertTrue(e.getMessage().contains("timed out"), e.getMessage());
        }
    }
}
