package org.github.sse.core.engine;

import io.spring.streamsource.Source;
import org.github.sse.core.api.Delivery;
import org.github.sse.core.api.Outcome;
import org.github.sse.core.api.SseFuture;
import org.github.sse.core.api.SseState;
import org.github.sse.core.api.StreamResult;
import org.jspecify.annotations.Nullable;

import java.io.IOException;
import java.time.Duration;
import java.util.Objects;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.Callable;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.Function;

/**
 * Framework-free virtual-thread SSE engine.
 *
 * <p>Each active session runs on two virtual threads: a producer (opens, reads, maps, and closes
 * the {@link Source}) and a writer (sends events, heartbeats, and terminal frames). Supports
 * {@code start}, {@code pause}, {@code resume} (continuing in exact order), and permanent {@code end}.
 */
public final class SseEngine {

    private static final System.Logger LOG = System.getLogger(SseEngine.class.getName());

    private final Semaphore permits;
    private final int queueCapacity;
    private final long heartbeatMillis;
    private final Set<Session<?, ?>> active = ConcurrentHashMap.newKeySet();
    private volatile boolean accepting = true;

    public SseEngine(int maxStreams, int queueCapacity, long heartbeatMillis) {
        if (maxStreams < 1 || queueCapacity < 1 || heartbeatMillis < 1) {
            throw new IllegalArgumentException("maxStreams, queueCapacity, and heartbeatMillis must be positive");
        }
        this.permits = new Semaphore(maxStreams);
        this.queueCapacity = queueCapacity;
        this.heartbeatMillis = heartbeatMillis;
    }

    /**
     * Creates a new session with a generated stream ID, or returns {@code null} when at capacity.
     */
    public <T, E> @Nullable Session<T, E> newSession(
            Callable<? extends Source<T>> opener,
            Function<? super T, ? extends E> mapper,
            Runnable onCancel,
            StreamOutput<E> out
    ) {
        return newSession(UUID.randomUUID().toString(), opener, mapper, onCancel, out, StreamListener.NONE, Delivery.BUFFERED);
    }

    /**
     * Creates a new session, or returns {@code null} when at capacity or shutting down.
     * A non-null session MUST be started (or aborted).
     */
    public <T, E> @Nullable Session<T, E> newSession(
            String streamId,
            Callable<? extends Source<T>> opener,
            Function<? super T, ? extends E> mapper,
            Runnable onCancel,
            StreamOutput<E> out,
            StreamListener listener,
            Delivery delivery
    ) {
        Objects.requireNonNull(streamId, "streamId must not be null");
        Objects.requireNonNull(opener, "opener must not be null");
        Objects.requireNonNull(mapper, "mapper must not be null");
        Objects.requireNonNull(onCancel, "onCancel must not be null");
        Objects.requireNonNull(out, "out must not be null");
        Objects.requireNonNull(listener, "listener must not be null");
        Objects.requireNonNull(delivery, "delivery must not be null");

        if (!accepting || !permits.tryAcquire()) {
            return null;
        }
        int window = (delivery == Delivery.STRICT) ? 1 : queueCapacity;
        var session = new Session<T, E>(streamId, opener, mapper, onCancel, out, listener, window);
        active.add(session);
        if (!accepting) {
            session.end();
        }
        return session;
    }

    public int activeStreams() {
        return active.size();
    }

    public int bufferedQueueCapacity() {
        return queueCapacity;
    }

    public void open() {
        accepting = true;
    }

    public void shutdown() {
        accepting = false;
        active.forEach(Session::end);
    }

    private enum Signal {
        DONE, FAILED, STOP
    }

    /**
     * Represents a single SSE streaming session backed by two virtual threads.
     */
    public final class Session<T, E> {

        private final String streamId;
        private final int window;
        private final BlockingQueue<Object> queue;
        private final ReentrantLock lock = new ReentrantLock();
        private final Condition stateChanged = lock.newCondition();
        private final AtomicInteger running = new AtomicInteger(2);
        private final Callable<? extends Source<T>> opener;
        private final Function<? super T, ? extends E> mapper;
        private final Runnable onCancel;
        private final StreamOutput<E> out;
        private final Semaphore turn;
        private final StreamListener listener;
        private final AtomicLong produced = new AtomicLong();
        private final AtomicLong consumed = new AtomicLong();
        private final AtomicBoolean cancelInvoked = new AtomicBoolean();
        private final SseFuture future;

        private boolean started;
        private boolean paused;
        private boolean stopped;
        private SseState state = SseState.READY;
        private long startNanos;

        private volatile @Nullable Thread producer;
        private volatile Outcome outcome = Outcome.CANCELLED;
        private volatile @Nullable Throwable failure;

        private Session(
                String streamId,
                Callable<? extends Source<T>> opener,
                Function<? super T, ? extends E> mapper,
                Runnable onCancel,
                StreamOutput<E> out,
                StreamListener listener,
                int window
        ) {
            this.streamId = streamId;
            this.window = window;
            this.listener = listener;
            this.queue = new ArrayBlockingQueue<>(window);
            this.turn = new Semaphore(window);
            this.opener = opener;
            this.mapper = mapper;
            this.onCancel = onCancel;
            this.out = out;
            this.startNanos = System.nanoTime();
            this.future = new SseFuture(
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

        public int queueCapacity() {
            return window;
        }

        public SseFuture future() {
            return future;
        }

        public SseState state() {
            lock.lock();
            try {
                return state;
            } finally {
                lock.unlock();
            }
        }

        public long produced() {
            return produced.get();
        }

        public long consumed() {
            return consumed.get();
        }

        /**
         * Starts the producer and writer virtual threads. If {@link #pause()} was called prior to
         * start, the session enters {@link SseState#PAUSED} and waits for {@link #resume()}.
         *
         * @return {@code true} if this call started the session, {@code false} if already started or closed
         */
        public boolean start() {
            lock.lock();
            try {
                if (started || state == SseState.CLOSED) {
                    return false;
                }
                started = true;
                startNanos = System.nanoTime();
                if (!stopped) {
                    state = paused ? SseState.PAUSED : SseState.RUNNING;
                }
            } finally {
                lock.unlock();
            }
            safely(listener::opened);
            this.producer = Thread.ofVirtual()
                    .name("sse-producer-" + streamId)
                    .start(this::produce);
            Thread.ofVirtual()
                    .name("sse-writer-" + streamId)
                    .start(this::write);
            return true;
        }

        /**
         * Pauses reading and writing without closing the source or dropping buffered/remaining items.
         * While paused, the writer continues sending heartbeats to keep the connection alive.
         *
         * @return {@code true} if the session is now paused (or was already paused),
         * {@code false} if stopped or closed
         */
        public boolean pause() {
            boolean changed = false;
            lock.lock();
            try {
                if (stopped || state == SseState.CLOSED) {
                    return false;
                }
                if (!paused) {
                    paused = true;
                    state = SseState.PAUSED;
                    changed = true;
                    stateChanged.signalAll();
                }
            } finally {
                lock.unlock();
            }
            if (changed) {
                safely(listener::paused);
            }
            return true;
        }

        /**
         * Resumes a paused session from the exact remaining queued and unread items.
         *
         * @return {@code true} if the session is active (or was already running),
         * {@code false} if stopped or closed
         */
        public boolean resume() {
            boolean changed = false;
            lock.lock();
            try {
                if (stopped || state == SseState.CLOSED) {
                    return false;
                }
                if (paused) {
                    paused = false;
                    state = started ? SseState.RUNNING : SseState.READY;
                    changed = true;
                    stateChanged.signalAll();
                }
            } finally {
                lock.unlock();
            }
            if (changed) {
                safely(listener::resumed);
            }
            return true;
        }

        /**
         * Releases the session slot if {@link #start()} was never called.
         * Safe to call after {@link #start()} (becomes a no-op).
         */
        public void abort() {
            boolean shouldRelease = false;
            lock.lock();
            try {
                if (!started && state != SseState.CLOSED) {
                    started = true;
                    stopped = true;
                    paused = false;
                    state = SseState.CLOSED;
                    shouldRelease = true;
                    stateChanged.signalAll();
                }
            } finally {
                lock.unlock();
            }
            if (shouldRelease) {
                queue.clear();
                active.remove(this);
                permits.release();
                StreamResult result = buildResult();
                safely(() -> listener.closed(result.outcome(), result.produced(), result.consumed()));
                future.complete(result);
            }
        }

        /**
         * Permanently ends the session. Safe to invoke from any thread, any number of times.
         *
         * @return {@code true} if this call initiated the stop, {@code false} if already stopped or closed
         */
        public boolean end() {
            boolean wasStarted;
            lock.lock();
            try {
                if (stopped || state == SseState.CLOSED) {
                    return false;
                }
                stopped = true;
                paused = false;
                wasStarted = started;
                state = wasStarted ? SseState.STOPPED : SseState.CLOSED;
                stateChanged.signalAll();
            } finally {
                lock.unlock();
            }

            queue.clear();
            if (!wasStarted) {
                active.remove(this);
                permits.release();
                StreamResult result = buildResult();
                safely(() -> listener.closed(result.outcome(), result.produced(), result.consumed()));
                future.complete(result);
                return true;
            }

            if (!queue.offer(Signal.STOP)) {
                LOG.log(System.Logger.Level.DEBUG, "Queue refilled during stop; writer will observe stopped flag");
            }
            Thread p = this.producer;
            if (p != null && p.isAlive()) {
                p.interrupt();
            }
            invokeCancelOnce();
            return true;
        }

        private void invokeCancelOnce() {
            if (cancelInvoked.compareAndSet(false, true)) {
                try {
                    onCancel.run();
                } catch (RuntimeException ex) {
                    LOG.log(System.Logger.Level.WARNING, "onCancel failed for streamId=" + streamId, ex);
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

        private boolean isStopped() {
            lock.lock();
            try {
                return stopped;
            } finally {
                lock.unlock();
            }
        }

        private boolean shouldHoldForPause() {
            lock.lock();
            try {
                return paused && !stopped;
            } finally {
                lock.unlock();
            }
        }

        private boolean awaitProducerRunnable() throws InterruptedException {
            lock.lock();
            try {
                while (paused && !stopped) {
                    stateChanged.await();
                }
                return !stopped;
            } finally {
                lock.unlock();
            }
        }

        private boolean awaitWriterRunnable() throws InterruptedException, IOException {
            while (true) {
                long waitNanos = TimeUnit.MILLISECONDS.toNanos(heartbeatMillis);
                lock.lock();
                try {
                    if (stopped) {
                        return false;
                    }
                    if (!paused) {
                        return true;
                    }
                    while (paused && !stopped) {
                        waitNanos = stateChanged.awaitNanos(waitNanos);
                        if (waitNanos <= 0) {
                            break;
                        }
                    }
                    if (stopped) {
                        return false;
                    }
                    if (!paused) {
                        return true;
                    }
                } finally {
                    lock.unlock();
                }
                out.heartbeat();
            }
        }

        private void produce() {
            try {
                if (isStopped()) {
                    return;
                }
                try (Source<T> source = opener.call()) {
                    while (awaitProducerRunnable()) {
                        turn.acquire();
                        if (!awaitProducerRunnable() || !source.receiveNext()) {
                            break;
                        }
                        E event = Objects.requireNonNull(mapper.apply(source.next()), "mapper returned null event");
                        if (isStopped()) {
                            break;
                        }
                        long seq = produced.incrementAndGet();
                        safely(() -> listener.produced(seq));
                        queue.put(event);
                    }
                    if (!isStopped()) {
                        queue.put(Signal.DONE);
                    }
                }
            } catch (Throwable ex) {
                if (!isStopped()) {
                    failure = ex;
                    LOG.log(System.Logger.Level.WARNING, "SSE source failed for streamId=" + streamId, ex);
                    try {
                        queue.put(Signal.FAILED);
                    } catch (InterruptedException interrupted) {
                        Thread.currentThread().interrupt();
                    }
                }
            } finally {
                release();
            }
        }

        @SuppressWarnings("unchecked")
        private void write() {
            boolean sourceFinished = false;
            Object pending = null;
            try {
                while (awaitWriterRunnable()) {
                    Object next;
                    if (pending != null) {
                        next = pending;
                        pending = null;
                    } else {
                        next = queue.poll(heartbeatMillis, TimeUnit.MILLISECONDS);
                    }
                    if (next == null) {
                        if (isStopped()) {
                            break;
                        }
                        out.heartbeat();
                    } else if (next == Signal.STOP) {
                        break;
                    } else {
                        if (shouldHoldForPause()) {
                            pending = next;
                            continue;
                        }
                        if (isStopped()) {
                            break;
                        }
                        if (next == Signal.DONE || next == Signal.FAILED) {
                            sourceFinished = true;
                            outcome = (next == Signal.DONE) ? Outcome.COMPLETED : Outcome.FAILED;
                            if (next == Signal.DONE) {
                                out.done();
                            } else {
                                out.failed();
                            }
                            break;
                        }
                        out.data((E) next);
                        long seq = consumed.incrementAndGet();
                        safely(() -> listener.consumed(seq));
                        turn.release();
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
                markStopped();
                queue.clear();
                try {
                    out.close();
                } catch (RuntimeException ex) {
                    LOG.log(System.Logger.Level.DEBUG, "SSE close failed for streamId=" + streamId, ex);
                }
                Thread p = this.producer;
                if (!sourceFinished) {
                    if (p != null && p.isAlive()) {
                        p.interrupt();
                    }
                    invokeCancelOnce();
                }
                release();
            }
        }

        private void markStopped() {
            lock.lock();
            try {
                stopped = true;
                paused = false;
                if (state != SseState.CLOSED) {
                    state = SseState.STOPPED;
                }
                stateChanged.signalAll();
            } finally {
                lock.unlock();
            }
        }

        private void release() {
            if (running.decrementAndGet() == 0) {
                lock.lock();
                try {
                    state = SseState.CLOSED;
                    stopped = true;
                    paused = false;
                    stateChanged.signalAll();
                } finally {
                    lock.unlock();
                }
                active.remove(this);
                permits.release();
                StreamResult result = buildResult();
                safely(() -> listener.closed(result.outcome(), result.produced(), result.consumed()));
                future.complete(result);
            }
        }

        private void safely(Runnable call) {
            try {
                call.run();
            } catch (RuntimeException ex) {
                LOG.log(System.Logger.Level.WARNING, "Stream listener failed", ex);
            }
        }
    }
}
