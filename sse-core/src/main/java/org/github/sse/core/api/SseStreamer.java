package org.github.sse.core.api;

/**
 * Core SDK abstraction for Server-Sent Events streaming on virtual threads.
 *
 * <p>Deliberately exposes exactly two abstract methods:
 * <ul>
 *     <li>{@link #streamSync(StreamRequest)} — synchronous blocking execution (default mode).</li>
 *     <li>{@link #streamAsync(StreamRequest)} — asynchronous execution returning a
 *     {@link SseFuture} with {@code start}, {@code pause}, {@code resume}, and {@code end} controls.</li>
 * </ul>
 */
public interface SseStreamer {

    /**
     * Streams synchronously on the current thread (recommended: virtual thread) and blocks
     * until the stream completes, fails, or is cancelled.
     *
     * @param request stream configuration and source/output callbacks
     * @param <T>     source item type
     * @param <E>     encoded event type
     * @return terminal stream result
     */
    <T, E> StreamResult streamSync(StreamRequest<T, E> request);

    /**
     * Streams asynchronously using virtual threads and immediately returns a
     * {@link java.util.concurrent.CompletableFuture}-compatible {@link SseFuture}
     * supporting {@code start}, {@code pause}, {@code resume}, and {@code end}.
     *
     * @param request stream configuration and source/output callbacks
     * @param <T>     source item type
     * @param <E>     encoded event type
     * @return controllable completion handle
     */
    <T, E> SseFuture streamAsync(StreamRequest<T, E> request);
}
