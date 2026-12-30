package org.github.sse.core.engine;

import java.time.Duration;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Semaphore;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.ReentrantLock;

/**
 * Tracks concurrency permits, active sessions, admission state, and graceful shutdown draining.
 */
final class StreamAdmissionControl {

    private final Semaphore permits;
    private final Set<StreamingSession<?, ?>> active = ConcurrentHashMap.newKeySet();
    private final ReentrantLock drainLock = new ReentrantLock();
    private final Condition drained = drainLock.newCondition();
    private volatile boolean accepting = true;

    StreamAdmissionControl(int maxStreams) {
        if (maxStreams < 1) {
            throw new IllegalArgumentException("maxStreams must be at least 1, got " + maxStreams);
        }
        this.permits = new Semaphore(maxStreams);
    }

    boolean tryAcquire() {
        return accepting && permits.tryAcquire();
    }

    boolean register(StreamingSession<?, ?> session) {
        active.add(session);
        if (!accepting) {
            session.end();
            return false;
        }
        return true;
    }

    void release(StreamingSession<?, ?> session) {
        active.remove(session);
        permits.release();
        if (active.isEmpty()) {
            drainLock.lock();
            try {
                if (active.isEmpty()) {
                    drained.signalAll();
                }
            } finally {
                drainLock.unlock();
            }
        }
    }

    int activeCount() {
        return active.size();
    }

    void open() {
        accepting = true;
    }

    void shutdown() {
        accepting = false;
        active.forEach(StreamingSession::end);
    }

    /**
     * Waits until all active sessions finish closing or the timeout expires.
     *
     * @return {@code true} if all sessions drained cleanly, {@code false} on timeout
     */
    boolean awaitTermination(Duration timeout) throws InterruptedException {
        Objects.requireNonNull(timeout, "timeout must not be null");
        long remainingNanos = timeout.toNanos();
        drainLock.lock();
        try {
            while (!active.isEmpty()) {
                if (remainingNanos <= 0) {
                    return false;
                }
                remainingNanos = drained.awaitNanos(remainingNanos);
            }
            return true;
        } finally {
            drainLock.unlock();
        }
    }
}
