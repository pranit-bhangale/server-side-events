package org.github.sse.core.api;

import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.function.BooleanSupplier;
import java.util.function.LongSupplier;
import java.util.function.Supplier;

/**
 * {@link CompletableFuture}-compatible handle for controlling an active SSE streaming session.
 *
 * <p>Supports {@link #start()}, {@link #pause()}, {@link #resume()}, and {@link #end()} while
 * retaining full {@link CompletableFuture} composition ({@code thenApply}, {@code thenAccept},
 * {@code whenComplete}, {@code join}, {@code get}, etc.).
 */
public final class SseFuture extends CompletableFuture<StreamResult> {

    private final String streamId;
    private final BooleanSupplier starter;
    private final BooleanSupplier pauser;
    private final BooleanSupplier resumer;
    private final BooleanSupplier ender;
    private final Supplier<SseState> stateSupplier;
    private final LongSupplier producedSupplier;
    private final LongSupplier consumedSupplier;

    public SseFuture(
            String streamId,
            BooleanSupplier starter,
            BooleanSupplier pauser,
            BooleanSupplier resumer,
            BooleanSupplier ender,
            Supplier<SseState> stateSupplier,
            LongSupplier producedSupplier,
            LongSupplier consumedSupplier
    ) {
        this.streamId = Objects.requireNonNull(streamId, "streamId must not be null");
        this.starter = Objects.requireNonNull(starter, "starter must not be null");
        this.pauser = Objects.requireNonNull(pauser, "pauser must not be null");
        this.resumer = Objects.requireNonNull(resumer, "resumer must not be null");
        this.ender = Objects.requireNonNull(ender, "ender must not be null");
        this.stateSupplier = Objects.requireNonNull(stateSupplier, "stateSupplier must not be null");
        this.producedSupplier = Objects.requireNonNull(producedSupplier, "producedSupplier must not be null");
        this.consumedSupplier = Objects.requireNonNull(consumedSupplier, "consumedSupplier must not be null");
    }

    /**
     * Returns the unique identifier of this streaming session.
     */
    public String streamId() {
        return streamId;
    }

    /**
     * Starts the session's producer and writer virtual threads.
     *
     * @return {@code true} if this call started the session, {@code false} if already started or closed
     */
    public boolean start() {
        return starter.getAsBoolean();
    }

    /**
     * Pauses reading and delivery without closing the source or dropping buffered items.
     * Heartbeats continue while paused.
     *
     * @return {@code true} if the stream is now paused (or already paused), {@code false} if stopped or closed
     */
    public boolean pause() {
        return pauser.getAsBoolean();
    }

    /**
     * Resumes a paused stream from the exact remaining queued and unread items.
     *
     * @return {@code true} if the stream is active (or already running), {@code false} if stopped or closed
     */
    public boolean resume() {
        return resumer.getAsBoolean();
    }

    /**
     * Permanently ends the streaming session and triggers cleanup/cancellation hooks.
     *
     * @return {@code true} if this call initiated the stop, {@code false} if already stopped or closed
     */
    public boolean end() {
        return ender.getAsBoolean();
    }

    /**
     * Cancels this future and permanently ends the underlying SSE session.
     */
    @Override
    public boolean cancel(boolean mayInterruptIfRunning) {
        ender.getAsBoolean();
        return super.cancel(mayInterruptIfRunning);
    }

    /**
     * Returns the current SSE lifecycle state of this session.
     *
     * <p>Named {@code sseState()} to avoid clashing with {@link java.util.concurrent.Future#state()}.
     */
    public SseState sseState() {
        return stateSupplier.get();
    }

    /**
     * Returns the number of items produced so far.
     */
    public long produced() {
        return producedSupplier.getAsLong();
    }

    /**
     * Returns the number of items written to the output so far.
     */
    public long consumed() {
        return consumedSupplier.getAsLong();
    }
}
