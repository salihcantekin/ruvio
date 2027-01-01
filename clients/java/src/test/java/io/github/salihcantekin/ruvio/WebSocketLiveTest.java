// SPDX-License-Identifier: MIT
package io.github.salihcantekin.ruvio;

import static org.junit.jupiter.api.Assertions.*;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

import io.github.salihcantekin.ruvio.args.ClientKillArgs;
import io.github.salihcantekin.ruvio.model.KeyValue;
import io.github.salihcantekin.ruvio.model.PubSubMessage;

import java.nio.file.Path;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/**
 * The HTTP gateway's WebSocket, which {@code scripts/run_with_servers.sh} starts: RUVIO_WS_URL, RUVIO_WSS_URL,
 * RUVIO_WS_PASSWORD and RUVIO_TLS_CA. Skipped without them.
 */
@Timeout(value = 60, unit = TimeUnit.SECONDS)
class WebSocketLiveTest {
    private static String env(String name) {
        String value = System.getenv(name);
        assumeTrue(value != null && !value.isEmpty(), name + " not set; WebSocket test skipped");
        return value;
    }

    private static RuvioOptions.Builder ws() {
        return RuvioOptions.builder().webSocketUrl(env("RUVIO_WS_URL")).password(env("RUVIO_WS_PASSWORD"))
                .commandTimeoutMillis(10_000);
    }

    private static RuvioOptions.Builder wss() {
        return RuvioOptions.builder().webSocketUrl(env("RUVIO_WSS_URL")).password(env("RUVIO_WS_PASSWORD"))
                .commandTimeoutMillis(10_000);
    }

    private static void commandsRun(RuvioClient<String, String> c) {
        c.set("ws:key", "value");
        assertEquals("value", c.get("ws:key"));
        String big = "x".repeat(300_000);
        c.set("ws:big", big);
        assertEquals(big, c.get("ws:big"));
        Pipeline<String, String> p = c.pipeline();
        CompletableFuture<Void> set = p.set("ws:p", big);
        CompletableFuture<String> get = p.get("ws:p");
        CompletableFuture<String> small = p.get("ws:key");
        p.sync();
        set.join();
        assertEquals(big, get.join());
        assertEquals("value", small.join());
    }

    @Test
    void commandsAndLargeValuesRunOverWs() {
        try (RuvioClient<String, String> c = RuvioClient.connect(ws().build())) {
            assertFalse(c.isCluster());
            commandsRun(c);
        }
    }

    @Test
    void transactionsRunOverWs() {
        try (RuvioClient<String, String> c = RuvioClient.connect(ws().build())) {
            c.del("ws:tx");
            try (Transaction<String, String> tx = c.multi()) {
                CompletableFuture<Long> incr = tx.incr("ws:tx");
                assertTrue(tx.exec());
                assertEquals(1L, incr.join());
            }
        }
    }

    @Test
    void aBlockingPopWaitsForAPush() {
        try (RuvioClient<String, String> c = RuvioClient.connect(ws().build());
                RuvioClient<String, String> blocked = c.dedicated()) {
            c.del("ws:jobs");
            CompletableFuture<KeyValue<String, String>> popped = blocked.async().blpop(20, "ws:jobs");
            c.rpush("ws:jobs", "job");
            assertEquals("job", popped.join().value());
        }
    }

    @Test
    void pubSubRunsOverWs() throws Exception {
        try (RuvioClient<String, String> c = RuvioClient.connect(ws().build())) {
            BlockingQueue<PubSubMessage> got = new LinkedBlockingQueue<>();
            try (RuvioPubSub sub = c.pubSub(got::add)) {
                sub.subscribe("ws-ch");
                assertEquals(1L, c.publish("ws-ch", "hi"));
                assertEquals("hi", got.poll(5, TimeUnit.SECONDS).payloadString());
            }
        }
    }

    @Test
    void aWrongPasswordIsRefused() {
        RuvioServerException e = assertThrows(RuvioServerException.class,
                () -> RuvioClient.connect(ws().password("not-the-password").build()));
        assertTrue(e.code().equals("WRONGPASS") || e.code().equals("ERR"), e.getMessage());
    }

    @Test
    void theSelectedDatabaseIsUsed() {
        try (RuvioClient<String, String> three = RuvioClient.connect(ws().database(3).build());
                RuvioClient<String, String> zero = RuvioClient.connect(ws().build())) {
            zero.del("ws:db");
            three.set("ws:db", "three");
            assertNull(zero.get("ws:db"));
            assertEquals("three", three.get("ws:db"));
            three.del("ws:db");
        }
    }

    @Test
    void aKilledConnectionIsOpenedAgain() {
        try (RuvioClient<String, String> c = RuvioClient.connect(ws().database(3).build());
                RuvioClient<String, String> other = RuvioClient.connect(ws().build())) {
            long before = c.clientId();
            other.clientKill(ClientKillArgs.id(before));
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(20);
            long after = before;
            while (after == before) {
                assertTrue(System.nanoTime() < deadline, "reconnected in time");
                try {
                    after = c.clientId();
                } catch (RuvioConnectionException e) {
                    // the drop has not been seen yet
                }
            }
            c.set("ws:again", "yes");
            assertEquals("yes", c.get("ws:again"));
            c.del("ws:again");
        }
    }

    @Test
    void commandsRunOverWssWithTheCa() {
        RuvioOptions o = wss().tls(RuvioTls.context(Path.of(env("RUVIO_TLS_CA")), null, null)).build();
        try (RuvioClient<String, String> c = RuvioClient.connect(o)) {
            commandsRun(c);
        }
    }

    @Test
    void wssWithoutTheCaIsRefused() {
        RuvioOptions o = wss().build();
        assertThrows(RuvioConnectionException.class, () -> RuvioClient.connect(o));
    }
}
