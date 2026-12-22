// SPDX-License-Identifier: MIT
package io.github.salihcantekin.ruvio;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

import java.io.IOException;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/** {@code withFallback}: only an outage reaches the fallback. */
@Timeout(value = 30, unit = TimeUnit.SECONDS)
class FallbackTest {
    @Test
    void onlyAnOutageReachesTheFallback() throws Exception {
        for (RuvioException error : new RuvioException[] {new RuvioServerException("LOADING dataset"),
                new RuvioServerException("MASTERDOWN link"), new RuvioServerException("CLUSTERDOWN down"),
                new RuvioConnectionException("closed"), new RuvioTimeoutException("slow")}) {
            assertEquals("fallback", RuvioErrors.withFallback(() -> {
                throw error;
            }, cause -> "fallback"));
            assertEquals("fallback", RuvioErrors.<String>withFallbackAsync(() -> failed(error),
                    cause -> CompletableFuture.completedFuture("fallback")).get());
        }
        for (String reply : new String[] {"TRYAGAIN moving", "READONLY replica", "NOREPLICAS", "WRONGTYPE key"}) {
            RuvioServerException error = new RuvioServerException(reply);
            assertSame(error, assertThrows(RuvioServerException.class, () -> RuvioErrors.withFallback(() -> {
                throw error;
            }, cause -> "fallback")));
            CompletableFuture<String> future = RuvioErrors.withFallbackAsync(() -> failed(error),
                    cause -> CompletableFuture.completedFuture("fallback"));
            assertSame(error, assertThrows(CompletionException.class, future::join).getCause());
        }
    }

    @Test
    void aServerThatDropsTheConnectionReachesTheFallback() throws IOException {
        try (ServerSocket server = new ServerSocket(0, 50, InetAddress.getLoopbackAddress())) {
            Thread dropping = new Thread(() -> {
                try {
                    while (true) {
                        server.accept().close();
                    }
                } catch (IOException closed) {
                    // The test closed the listener.
                }
            });
            dropping.setDaemon(true);
            dropping.start();
            RuvioOptions options = RuvioOptions.builder().host("127.0.0.1").port(server.getLocalPort())
                    .commandTimeoutMillis(10_000).build();

            String value = RuvioErrors.withFallback(() -> {
                try (RuvioClient<String, String> client = RuvioClient.connect(options)) {
                    return client.get("key");
                }
            }, cause -> "fallback");

            assertEquals("fallback", value);
        }
    }

    @Test
    void aWrongTypeReplyReachesTheCaller() {
        assumeTrue(Live.ADDR != null && !Live.ADDR.isEmpty(), "RUVIO_TEST_ADDR not set; live test skipped");
        try (RuvioClient<String, String> client = RuvioClient.connect(Live.options(3))) {
            client.del("fallback:list");
            client.rpush("fallback:list", "a");
            RuvioServerException error = assertThrows(RuvioServerException.class,
                    () -> RuvioErrors.withFallback(() -> client.get("fallback:list"), cause -> "fallback"));
            assertEquals("WRONGTYPE", error.code());
            client.del("fallback:list");
        }
    }

    private static CompletableFuture<String> failed(Throwable error) {
        CompletableFuture<String> future = new CompletableFuture<>();
        future.completeExceptionally(error);
        return future;
    }
}
