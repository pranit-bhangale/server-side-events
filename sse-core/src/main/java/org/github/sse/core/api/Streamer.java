package org.github.sse.core.api;

import java.util.Objects;

/**
 * Core fluent SDK abstraction for Server-Sent Events streaming on virtual threads.
 */
public interface Streamer {

    /**
     * Selects the delivery mode for synchronous blocking streaming and returns a fluent stage
     * bound to that mode's channel factory and parameters.
     */
    SyncStreamStage streamSync(Delivery mode);

    /**
     * Selects the delivery mode for asynchronous virtual-thread streaming and returns a fluent
     * stage bound to that mode's channel factory and parameters.
     */
    AsyncStreamStage streamAsync(Delivery mode);

    /** Convenience overload delegating to {@code streamSync(mode).stream(request)}. */
    default <T, E> StreamResult streamSync(Delivery mode, StreamRequest<T, E> request) {
        Objects.requireNonNull(mode, "mode must not be null");
        Objects.requireNonNull(request, "request must not be null");
        return streamSync(mode).stream(request);
    }

    /** Convenience overload delegating to {@code streamAsync(mode).stream(request)}. */
    default <T, E> StreamingFuture streamAsync(Delivery mode, StreamRequest<T, E> request) {
        Objects.requireNonNull(mode, "mode must not be null");
        Objects.requireNonNull(request, "request must not be null");
        return streamAsync(mode).stream(request);
    }

    /** Fluent terminal stage executing a synchronous stream for a chosen {@link Delivery} mode. */
    @FunctionalInterface
    interface SyncStreamStage {
        <T, E> StreamResult stream(StreamRequest<T, E> request);
    }

    /** Fluent terminal stage executing an asynchronous stream for a chosen {@link Delivery} mode. */
    @FunctionalInterface
    interface AsyncStreamStage {
        <T, E> StreamingFuture stream(StreamRequest<T, E> request);
    }
}
