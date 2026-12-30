package org.github.sse.core.api;

import org.jspecify.annotations.Nullable;

import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.function.BooleanSupplier;
import java.util.function.LongSupplier;
import java.util.function.Supplier;

/**
 * {@link CompletableFuture}-compatible handle for controlling an active SSE streaming session.
 */
public final class StreamingFuture extends CompletableFuture<StreamResult> {

    private final String streamId;
    private volatile @Nullable Handle handle;
    private volatile long finalProduced;
    private volatile long finalConsumed;

    public StreamingFuture(
            String streamId,
            BooleanSupplier starter,
            BooleanSupplier pauser,
            BooleanSupplier resumer,
            BooleanSupplier ender,
            Supplier<StreamingState> stateSupplier,
            LongSupplier producedSupplier,
            LongSupplier consumedSupplier
    ) {
        this.streamId = Objects.requireNonNull(streamId, "streamId must not be null");
        this.handle = new Handle(
                Objects.requireNonNull(starter, "starter must not be null"),
                Objects.requireNonNull(pauser, "pauser must not be null"),
                Objects.requireNonNull(resumer, "resumer must not be null"),
                Objects.requireNonNull(ender, "ender must not be null"),
                Objects.requireNonNull(stateSupplier, "stateSupplier must not be null"),
                Objects.requireNonNull(producedSupplier, "producedSupplier must not be null"),
                Objects.requireNonNull(consumedSupplier, "consumedSupplier must not be null")
        );
    }

    /** Returns the unique identifier of this streaming session. */
    public String streamId() {
        return streamId;
    }

    /**
     * Starts the session's producer and writer virtual threads.
     *
     * @return {@code true} if this call started the session, {@code false} if already started or closed
     */
    public boolean start() {
        Handle current = this.handle;
        return current != null && current.starter().getAsBoolean();
    }

    /**
     * Pauses reading and delivery without closing the source or dropping buffered items.
     *
     * @return {@code true} if paused (or already paused), {@code false} if stopped or closed
     */
    public boolean pause() {
        Handle current = this.handle;
        return current != null && current.pauser().getAsBoolean();
    }

    /**
     * Resumes a paused stream from the exact remaining queued and unread items.
     *
     * @return {@code true} if active (or already running), {@code false} if stopped or closed
     */
    public boolean resume() {
        Handle current = this.handle;
        return current != null && current.resumer().getAsBoolean();
    }

    /**
     * Permanently ends the streaming session and triggers cleanup/cancellation hooks.
     *
     * @return {@code true} if this call initiated the stop, {@code false} if already stopped or closed
     */
    public boolean end() {
        Handle current = this.handle;
        return current != null && current.ender().getAsBoolean();
    }

    @Override
    public boolean complete(StreamResult value) {
        finalProduced = value.produced();
        finalConsumed = value.consumed();
        boolean completed = super.complete(value);
        detach();
        return completed;
    }

    @Override
    public boolean completeExceptionally(Throwable ex) {
        snapshotCounts();
        boolean completed = super.completeExceptionally(ex);
        detach();
        return completed;
    }

    @Override
    public boolean cancel(boolean mayInterruptIfRunning) {
        Handle current = this.handle;
        if (current != null) {
            current.ender().getAsBoolean();
            snapshotCounts();
        }
        boolean cancelled = super.cancel(mayInterruptIfRunning);
        detach();
        return cancelled;
    }

    /**
     * Returns the current SSE lifecycle state of this session ({@link StreamingState#CLOSED}
     * once completed and detached).
     *
     * <p>Named {@code sseState()} to avoid clashing with {@link java.util.concurrent.Future#state()}.
     */
    public StreamingState sseState() {
        Handle current = this.handle;
        return (current != null) ? current.stateSupplier().get() : StreamingState.CLOSED;
    }

    /** Returns the number of items produced so far (or final count after completion). */
    public long produced() {
        Handle current = this.handle;
        return (current != null) ? current.producedSupplier().getAsLong() : finalProduced;
    }

    /** Returns the number of items written to the output so far (or final count after completion). */
    public long consumed() {
        Handle current = this.handle;
        return (current != null) ? current.consumedSupplier().getAsLong() : finalConsumed;
    }

    /** Returns {@code true} once the underlying session reference has been released for GC. */
    public boolean isDetached() {
        return handle == null;
    }

    private void snapshotCounts() {
        Handle current = this.handle;
        if (current != null) {
            finalProduced = current.producedSupplier().getAsLong();
            finalConsumed = current.consumedSupplier().getAsLong();
        }
    }

    private void detach() {
        this.handle = null;
    }

    private record Handle(
            BooleanSupplier starter,
            BooleanSupplier pauser,
            BooleanSupplier resumer,
            BooleanSupplier ender,
            Supplier<StreamingState> stateSupplier,
            LongSupplier producedSupplier,
            LongSupplier consumedSupplier
    ) {
    }
}
