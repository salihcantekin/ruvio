// SPDX-License-Identifier: MIT
package io.github.salihcantekin.ruvio;

import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ExecutionException;
import java.util.function.Function;
import java.util.function.Supplier;

/**
 * Sorts the exceptions a Ruvio call throws, for a retry or circuit-breaker policy of your own (resilience4j,
 * Failsafe or a loop): whether trying again later can succeed, and whether the failed call may already have
 * changed data. A {@link CompletionException} or {@link ExecutionException} from the async API is judged by its
 * cause.
 *
 * <p>The client already follows {@code MOVED}/{@code ASK}, waits out {@code TRYAGAIN} during a slot move and finds
 * a new primary after a failover; these helpers judge what still reaches the caller. Retry a call only when
 * {@link #isTransient} is true and either the command is safe to repeat (a read, a {@code SET} of the same value, a
 * command carrying an idempotency key) or {@link #mayHaveRun} is false:
 *
 * <pre>{@code
 * RetryConfig config = RetryConfig.custom()
 *     .maxAttempts(3)
 *     // INCR is not safe to repeat: retry it only when it surely did not run.
 *     .retryOnException(e -> RuvioErrors.isTransient(e) && !RuvioErrors.mayHaveRun(e))
 *     .build();
 * long visits = Retry.of("visits", config).executeSupplier(() -> client.incr("visits"));
 * }</pre>
 */
public final class RuvioErrors {
    private RuvioErrors() {
    }

    /**
     * Tells whether the same call can succeed later without any change on the caller's side: the connection failed
     * or could not be opened ({@link RuvioConnectionException}), no reply came in time
     * ({@link RuvioTimeoutException}), or the server answered {@code LOADING}, {@code MASTERDOWN},
     * {@code CLUSTERDOWN}, {@code TRYAGAIN}, {@code READONLY} or {@code NOREPLICAS}. False for every other server
     * reply (such as {@code WRONGTYPE}, {@code OOM} or a syntax error), for an interrupted or cancelled wait and for
     * any other exception.
     *
     * @param error the exception the call threw
     * @return whether retrying later can succeed
     */
    public static boolean isTransient(Throwable error) {
        Throwable e = unwrap(error);
        if (e instanceof RuvioServerException) {
            switch (((RuvioServerException) e).code()) {
                case "LOADING":
                case "MASTERDOWN":
                case "CLUSTERDOWN":
                case "TRYAGAIN":
                case "READONLY":
                case "NOREPLICAS":
                    return true;
                default:
                    return false;
            }
        }
        return e instanceof RuvioConnectionException || e instanceof RuvioTimeoutException;
    }

    /**
     * Tells whether the failed call may have changed data, so repeating a write that is not safe to repeat could
     * apply it twice. False only for a server error reply, which the server sends instead of running the command;
     * {@code NOREPLICAS} is the exception, because the write was applied on the primary and only the replica
     * confirmation timed out. A failed connection, a timeout or an interrupted wait may have run.
     *
     * @param error the exception the call threw
     * @return whether the command may have been applied
     */
    public static boolean mayHaveRun(Throwable error) {
        Throwable e = unwrap(error);
        if (e instanceof RuvioServerException) {
            return "NOREPLICAS".equals(((RuvioServerException) e).code());
        }
        return true;
    }

    /**
     * Tells whether Ruvio could not be reached or is not serving: the connection failed or could not be opened
     * ({@link RuvioConnectionException}), no reply came in time ({@link RuvioTimeoutException}), or the server
     * answered {@code LOADING}, {@code MASTERDOWN} or {@code CLUSTERDOWN}. Narrower than {@link #isTransient}:
     * {@code TRYAGAIN}, {@code READONLY} and {@code NOREPLICAS} come from a server that is there.
     *
     * @param error the exception the call threw
     * @return whether the error is an outage
     */
    public static boolean isOutage(Throwable error) {
        Throwable e = unwrap(error);
        if (e instanceof RuvioServerException) {
            String code = ((RuvioServerException) e).code();
            return "LOADING".equals(code) || "MASTERDOWN".equals(code) || "CLUSTERDOWN".equals(code);
        }
        return e instanceof RuvioConnectionException || e instanceof RuvioTimeoutException;
    }

    /**
     * Runs {@code call} and, when it fails because of an outage ({@link #isOutage}), runs {@code fallback} with that
     * error instead. Every other exception, such as a {@code WRONGTYPE} reply, is thrown as it is.
     *
     * <p>A write that timed out or lost its connection may already have run on the server, so a fallback that writes
     * the same data elsewhere can apply it twice.
     *
     * <pre>{@code
     * String name = RuvioErrors.withFallback(
     *     () -> client.get("user:1:name"),
     *     error -> database.loadName(1));
     * }</pre>
     *
     * @param <T> what the call returns
     * @param call the Ruvio call
     * @param fallback what to do during an outage; it gets the outage error, to log it
     * @return the result of the call, or of the fallback during an outage
     */
    public static <T> T withFallback(Supplier<? extends T> call, Function<? super RuvioException, ? extends T> fallback) {
        Objects.requireNonNull(call, "call");
        Objects.requireNonNull(fallback, "fallback");
        try {
            return call.get();
        } catch (RuntimeException error) {
            if (!isOutage(error)) {
                throw error;
            }
            return fallback.apply((RuvioException) unwrap(error));
        }
    }

    /**
     * {@link #withFallback} for the async API.
     *
     * @param <T> what the call returns
     * @param call the Ruvio call
     * @param fallback what to do during an outage; it gets the outage error, to log it
     * @return a future with the result of the call, or of the fallback during an outage
     */
    public static <T> CompletableFuture<T> withFallbackAsync(Supplier<? extends CompletionStage<T>> call,
            Function<? super RuvioException, ? extends CompletionStage<T>> fallback) {
        Objects.requireNonNull(call, "call");
        Objects.requireNonNull(fallback, "fallback");
        CompletionStage<T> first;
        try {
            first = call.get();
        } catch (RuntimeException error) {
            first = failed(error);
        }
        return first.handle((value, error) -> {
            if (error == null) {
                return CompletableFuture.completedFuture(value);
            }
            if (!isOutage(error)) {
                return RuvioErrors.<T>failed(error);
            }
            return fallback.apply((RuvioException) unwrap(error)).toCompletableFuture();
        }).thenCompose(Function.identity()).toCompletableFuture();
    }

    private static <T> CompletableFuture<T> failed(Throwable error) {
        CompletableFuture<T> future = new CompletableFuture<>();
        future.completeExceptionally(error);
        return future;
    }

    private static Throwable unwrap(Throwable error) {
        if (error == null) {
            throw new NullPointerException("error");
        }
        Throwable e = error;
        while ((e instanceof CompletionException || e instanceof ExecutionException) && e.getCause() != null) {
            e = e.getCause();
        }
        return e;
    }
}
