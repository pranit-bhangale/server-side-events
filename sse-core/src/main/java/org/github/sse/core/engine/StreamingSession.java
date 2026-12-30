package org.github.sse.core.engine;

import io.spring.streamsource.Source;
import org.github.sse.core.api.Delivery;
import org.github.sse.core.api.Outcome;
import org.github.sse.core.api.StreamResult;
import org.github.sse.core.api.StreamingFuture;
import org.github.sse.core.api.StreamingState;
import org.github.sse.core.channel.DeliveryChannel;
import org.github.sse.core.channel.StreamItem;
import org.jspecify.annotations.Nullable;

import java.io.IOException;
import java.time.Duration;
import java.util.Objects;
import java.util.concurrent.Callable;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Consumer;
import java.util.function.Function;

/**
 * Coordinates the producer and writer virtual threads for a single SSE streaming session.
 *
 * <p>Uses a single-lock {@link DeliveryChannel} and {@link SessionStateMachine} to guarantee
 * race-free backpressure, exact-order pause/resume, bounded pause duration, and strict
 * once-only resource cleanup.
 *
 * @param <T> source item type
 * @param <E> encoded event type
 */
public final class StreamingSession<T, E> {

    private static final System.Logger LOG = System.getLogger(StreamingSession.class.getName());

    private final String streamId;
    private final Delivery mode;
    private final DeliveryChannel<E> channel;
    private final Duration heartbeatInterval;
    private final Duration maxPauseDuration;
    private final Duration maxDuration;
    private final SessionStateMachine stateMachine = new SessionStateMachine();
    private final AtomicInteger runningThreads = new AtomicInteger(2);
    private final AtomicLong produced = new AtomicLong();
    private final AtomicLong consumed = new AtomicLong();
    private final AtomicBoolean pendingPauseNotification = new AtomicBoolean();
    private final AtomicBoolean pendingResumeNotification = new AtomicBoolean();
    private final AtomicBoolean cancelInvoked = new AtomicBoolean();
    private final AtomicBoolean outputClosed = new AtomicBoolean();
    private final Callable<? extends Source<T>> opener;
    private final Function<? super T, ? extends E> mapper;
    private final Runnable onCancel;
    private final StreamOutput<E> out;
    private final StreamListener listener;
    private final Consumer<StreamingSession<T, E>> onRelease;
    private final StreamingFuture future;

    private volatile long startNanos;
    private volatile @Nullable Thread producerThread;
    private volatile Outcome outcome = Outcome.CANCELLED;
    private volatile @Nullable Throwable failure;

    StreamingSession(
            String streamId, Delivery mode, DeliveryChannel<E> channel,
            Duration heartbeatInterval, Duration maxPauseDuration, Duration maxDuration,
            Callable<? extends Source<T>> opener,
            Function<? super T, ? extends E> mapper,
            Runnable onCancel, StreamOutput<E> out,
            StreamListener listener, Consumer<StreamingSession<T, E>> onRelease
    ) {
        this.streamId = streamId;
        this.mode = mode;
        this.channel = channel;
        this.heartbeatInterval = heartbeatInterval;
        this.maxPauseDuration = maxPauseDuration;
        this.maxDuration = maxDuration;
        this.opener = opener;
        this.mapper = mapper;
        this.onCancel = onCancel;
        this.out = out;
        this.listener = listener;
        this.onRelease = onRelease;
        this.startNanos = System.nanoTime();
        this.future = new StreamingFuture(
                streamId,
                this::start,
                this::pause,
                this::resume,
                this::end,
                this::state,
                produced::get,
                consumed::get
        );
    }

    public String streamId() {
        return streamId;
    }

    public Delivery mode() {
        return mode;
    }

    public int queueCapacity() {
        return channel.capacity();
    }

    public StreamingFuture future() {
        return future;
    }

    public StreamingState state() {
        return stateMachine.current();
    }

    public long produced() {
        return produced.get();
    }

    public long consumed() {
        return consumed.get();
    }

    /**
     * Starts producer and writer virtual threads. If {@link #pause()} was called prior to start,
     * the session enters {@link StreamingState#PAUSED} and waits for {@link #resume()}.
     */
    public boolean start() {
        if (!stateMachine.start()) {
            return false;
        }
        startNanos = System.nanoTime();
        safely(listener::opened);
        Thread producer = Thread.ofVirtual()
                .name("sse-producer-" + streamId)
                .start(this::produce);
        this.producerThread = producer;
        if (stateMachine.isStopped()) {
            producer.interrupt();
        }
        Thread.ofVirtual()
                .name("sse-writer-" + streamId)
                .start(this::write);
        return true;
    }

    /**
     * Pauses reading and writing without closing the source or dropping buffered items.
     */
    public boolean pause() {
        return switch (stateMachine.pause()) {
            case CHANGED -> {
                pendingResumeNotification.set(false);
                pendingPauseNotification.set(true);
                channel.wakeup();
                safely(listener::paused);
                yield true;
            }
            case ALREADY_IN_STATE -> true;
            case REJECTED -> false;
        };
    }

    /**
     * Resumes a paused session from the exact remaining queued and unread items.
     */
    public boolean resume() {
        return switch (stateMachine.resume()) {
            case CHANGED -> {
                pendingPauseNotification.set(false);
                pendingResumeNotification.set(true);
                safely(listener::resumed);
                yield true;
            }
            case ALREADY_IN_STATE -> true;
            case REJECTED -> false;
        };
    }

    /**
     * Releases the session slot if {@link #start()} was never called.
     */
    public void abort() {
        if (stateMachine.abortFromReady()) {
            channel.stop();
            closeOutputOnce();
            onRelease.accept(this);
            StreamResult result = buildResult();
            safely(() -> listener.closed(result.outcome(), result.produced(), result.consumed()));
            future.complete(result);
        }
    }

    private void closeOutputOnce() {
        if (outputClosed.compareAndSet(false, true)) {
            try {
                out.close();
            } catch (RuntimeException ex) {
                LOG.log(System.Logger.Level.DEBUG, "SSE close failed for streamId=" + streamId, ex);
            }
        }
    }

    private StreamResult buildResult() {
        Duration elapsed = Duration.ofNanos(Math.max(0L, System.nanoTime() - startNanos));
        return StreamResult.builder(streamId, outcome)
                .produced(produced.get())
                .consumed(consumed.get())
                .duration(elapsed)
                .error(failure)
                .build();
    }

    private long remainingDurationNanos(long maxDurationNanos) {
        if (maxDurationNanos == Long.MAX_VALUE) {
            return Long.MAX_VALUE;
        }
        return maxDurationNanos - Math.max(0L, System.nanoTime() - startNanos);
    }

    private static long toNanosSaturated(Duration duration) {
        try {
            return duration.toNanos();
        } catch (ArithmeticException overflow) {
            return Long.MAX_VALUE;
        }
    }

    private static void safely(Runnable call) {
        try {
            call.run();
        } catch (RuntimeException ex) {
            LOG.log(System.Logger.Level.WARNING, "Stream listener failed", ex);
        }
    }

    /**
     * Permanently ends the session. Safe to invoke from any thread, any number of times.
     */
    public boolean end() {
        return switch (stateMachine.requestStop()) {
            case ALREADY_TERMINAL -> false;
            case CLOSED_IMMEDIATELY -> {
                channel.stop();
                closeOutputOnce();
                invokeCancelOnce();
                onRelease.accept(this);
                StreamResult result = buildResult();
                safely(() -> listener.closed(result.outcome(), result.produced(), result.consumed()));
                future.complete(result);
                yield true;
            }
            case STOPPING -> {
                channel.stop();
                Thread producer = this.producerThread;
                if (producer != null && producer.isAlive()) {
                    producer.interrupt();
                }
                safely(listener::stopped);
                yield true;
            }
        };
    }

    private void produce() {
        try {
            if (stateMachine.isStopped()) {
                return;
            }
            try (Source<T> source = Objects.requireNonNull(opener.call(), "Source opener returned null")) {
                while (stateMachine.awaitProducerActive()) {
                    if (!channel.awaitCredit()) {
                        return;
                    }
                    if (!stateMachine.awaitProducerActive() || !source.receiveNext()) {
                        break;
                    }
                    T nextItem = Objects.requireNonNull(source.next(), "Source returned null item");
                    E event = Objects.requireNonNull(mapper.apply(nextItem), "mapper returned null event");
                    if (stateMachine.isStopped()) {
                        return;
                    }
                    if (!channel.publish(new StreamItem.Data<>(event))) {
                        return;
                    }
                    long seq = produced.incrementAndGet();
                    safely(() -> listener.produced(seq));
                }
                if (!stateMachine.isStopped()) {
                    channel.publish(new StreamItem.Done<>());
                }
            }
        } catch (InterruptedException ex) {
            Thread.currentThread().interrupt();
            if (!stateMachine.isStopped()) {
                failure = ex;
                publishFailureSafely();
            }
        } catch (Throwable ex) {
            if (!stateMachine.isStopped()) {
                failure = ex;
                LOG.log(System.Logger.Level.WARNING, "SSE source failed for streamId=" + streamId, ex);
                publishFailureSafely();
            }
        } finally {
            releaseThread();
        }
    }

    private void publishFailureSafely() {
        try {
            channel.publish(new StreamItem.Failed<>());
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
        }
    }

    private void write() {
        boolean sourceFinished = false;
        StreamItem<E> pending = null;
        long heartbeatNanos = toNanosSaturated(heartbeatInterval);
        long maxDurationNanos = toNanosSaturated(maxDuration);
        try {
            out.opened();
            while (true) {
                flushPendingStateEvents();
                long remainingDurationNanos = remainingDurationNanos(maxDurationNanos);
                if (remainingDurationNanos <= 0L) {
                    LOG.log(System.Logger.Level.INFO,
                            "Auto-stopping streamId=" + streamId + " after maxDuration=" + maxDuration);
                    end();
                    return;
                }
                Duration stepWait = Duration.ofNanos(Math.min(heartbeatNanos, remainingDurationNanos));
                switch (stateMachine.awaitWriter(stepWait, maxPauseDuration)) {
                    case STOP -> {
                        return;
                    }
                    case PAUSE_EXPIRED -> {
                        LOG.log(System.Logger.Level.INFO,
                                "Auto-stopping streamId=" + streamId + " after maxPauseDuration=" + maxPauseDuration);
                        end();
                        return;
                    }
                    case HEARTBEAT -> {
                        if (remainingDurationNanos(maxDurationNanos) <= 0L) {
                            LOG.log(System.Logger.Level.INFO,
                                    "Auto-stopping streamId=" + streamId + " after maxDuration=" + maxDuration);
                            end();
                            return;
                        }
                        out.heartbeat();
                        continue;
                    }
                    case ACTIVE -> {
                        // Proceed to poll/deliver next item.
                    }
                }
                flushPendingStateEvents();
                remainingDurationNanos = remainingDurationNanos(maxDurationNanos);
                if (remainingDurationNanos <= 0L) {
                    LOG.log(System.Logger.Level.INFO,
                            "Auto-stopping streamId=" + streamId + " after maxDuration=" + maxDuration);
                    end();
                    return;
                }

                StreamItem<E> item;
                if (pending != null) {
                    item = pending;
                    pending = null;
                } else {
                    item = channel.poll(Duration.ofNanos(Math.min(heartbeatNanos, remainingDurationNanos)));
                }

                if (item == null) {
                    if (stateMachine.isStopped()) {
                        return;
                    }
                    if (stateMachine.isPaused()) {
                        // Woken by pause(): loop immediately to flush PAUSED state event without spurious heartbeat.
                        continue;
                    }
                    if (remainingDurationNanos(maxDurationNanos) <= 0L) {
                        LOG.log(System.Logger.Level.INFO,
                                "Auto-stopping streamId=" + streamId + " after maxDuration=" + maxDuration);
                        end();
                        return;
                    }
                    out.heartbeat();
                    continue;
                }

                switch (item) {
                    case StreamItem.Stop<E>() -> {
                        return;
                    }
                    case StreamItem.Done<E>(), StreamItem.Failed<E>(), StreamItem.Data<E> _
                            when stateMachine.isPaused() -> pending = item;
                    case StreamItem.Done<E>() -> {
                        if (stateMachine.isStopped()) {
                            return;
                        }
                        sourceFinished = true;
                        outcome = Outcome.COMPLETED;
                        out.done();
                        return;
                    }
                    case StreamItem.Failed<E>() -> {
                        if (stateMachine.isStopped()) {
                            return;
                        }
                        sourceFinished = true;
                        outcome = Outcome.FAILED;
                        out.failed();
                        return;
                    }
                    case StreamItem.Data<E>(var event) -> {
                        if (stateMachine.isStopped()) {
                            return;
                        }
                        out.data(event);
                        long seq = consumed.incrementAndGet();
                        safely(() -> listener.consumed(seq));
                        channel.ack();
                    }
                }
            }
        } catch (IOException | IllegalStateException disconnected) {
            LOG.log(System.Logger.Level.DEBUG, "SSE client disconnected for streamId=" + streamId, disconnected);
        } catch (InterruptedException ex) {
            Thread.currentThread().interrupt();
        } catch (RuntimeException ex) {
            failure = ex;
            outcome = Outcome.FAILED;
            LOG.log(System.Logger.Level.WARNING, "SSE write failed for streamId=" + streamId, ex);
        } finally {
            pending = null;
            if (stateMachine.markStopped()) {
                safely(listener::stopped);
            }
            channel.stop();
            closeOutputOnce();
            if (!sourceFinished) {
                invokeCancelOnce();
            }
            releaseThread();
        }
    }

    private void flushPendingStateEvents() throws IOException {
        if (pendingPauseNotification.compareAndSet(true, false)) {
            out.stateChanged(StreamingState.PAUSED);
        }
        if (pendingResumeNotification.compareAndSet(true, false)) {
            out.stateChanged(StreamingState.RESUMED);
        }
    }

    private void invokeCancelOnce() {
        Thread producer = this.producerThread;
        if (producer != null && producer.isAlive()) {
            producer.interrupt();
        }
        if (cancelInvoked.compareAndSet(false, true)) {
            try {
                onCancel.run();
            } catch (RuntimeException ex) {
                LOG.log(System.Logger.Level.WARNING, "onCancel failed for streamId=" + streamId, ex);
            }
        }
    }

    private void releaseThread() {
        if (runningThreads.decrementAndGet() == 0) {
            this.producerThread = null;
            stateMachine.markClosed();
            onRelease.accept(this);
            StreamResult result = buildResult();
            safely(() -> listener.closed(result.outcome(), result.produced(), result.consumed()));
            future.complete(result);
        }
    }
}
