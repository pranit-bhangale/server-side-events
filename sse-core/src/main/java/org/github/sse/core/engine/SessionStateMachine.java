package org.github.sse.core.engine;

import org.github.sse.core.api.StreamingState;

import java.time.Duration;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.ReentrantLock;

/**
 * Thread-safe state machine guarding all {@link StreamingState} transitions for a single session.
 * Single source of truth for {@code READY -> RUNNING <-> PAUSED <-> RESUMED -> STOPPED -> CLOSED}.
 */
final class SessionStateMachine {

    private final ReentrantLock lock = new ReentrantLock();
    private final Condition stateChanged = lock.newCondition();
    private StreamingState state = StreamingState.READY;
    private boolean started;
    private boolean pausedBeforeStart;
    private long pausedAtNanos;

    StreamingState current() {
        lock.lock();
        try {
            return state;
        } finally {
            lock.unlock();
        }
    }

    boolean isStopped() {
        lock.lock();
        try {
            return state.isTerminal();
        } finally {
            lock.unlock();
        }
    }

    boolean isPaused() {
        lock.lock();
        try {
            return state == StreamingState.PAUSED;
        } finally {
            lock.unlock();
        }
    }

    /**
     * Marks the session started. If {@link #pause()} was invoked prior to start,
     * the session remains in {@link StreamingState#PAUSED} and waits for {@link #resume()}.
     */
    boolean start() {
        lock.lock();
        try {
            if (started || state.isTerminal()) {
                return false;
            }
            started = true;
            if (pausedBeforeStart) {
                state = StreamingState.PAUSED;
                if (pausedAtNanos == 0L) {
                    pausedAtNanos = System.nanoTime();
                }
            } else {
                state = StreamingState.RUNNING;
            }
            stateChanged.signalAll();
            return true;
        } finally {
            lock.unlock();
        }
    }

    TransitionResult pause() {
        lock.lock();
        try {
            if (state == StreamingState.PAUSED) {
                return TransitionResult.ALREADY_IN_STATE;
            }
            if (!state.canPause()) {
                return TransitionResult.REJECTED;
            }
            if (!started) {
                pausedBeforeStart = true;
            }
            state = StreamingState.PAUSED;
            pausedAtNanos = System.nanoTime();
            stateChanged.signalAll();
            return TransitionResult.CHANGED;
        } finally {
            lock.unlock();
        }
    }

    TransitionResult resume() {
        lock.lock();
        try {
            if (state.isActive() || (state == StreamingState.READY && !pausedBeforeStart)) {
                return TransitionResult.ALREADY_IN_STATE;
            }
            if (!state.canResume()) {
                return TransitionResult.REJECTED;
            }
            pausedBeforeStart = false;
            pausedAtNanos = 0L;
            state = started ? StreamingState.RESUMED : StreamingState.READY;
            stateChanged.signalAll();
            return TransitionResult.CHANGED;
        } finally {
            lock.unlock();
        }
    }

    boolean abortFromReady() {
        lock.lock();
        try {
            if (!started && !state.isTerminal()) {
                started = true;
                pausedBeforeStart = false;
                pausedAtNanos = 0L;
                state = StreamingState.CLOSED;
                stateChanged.signalAll();
                return true;
            }
            return false;
        } finally {
            lock.unlock();
        }
    }

    StopResult requestStop() {
        lock.lock();
        try {
            if (!state.canStop()) {
                return StopResult.ALREADY_TERMINAL;
            }
            pausedBeforeStart = false;
            pausedAtNanos = 0L;
            if (!started) {
                started = true;
                state = StreamingState.CLOSED;
                stateChanged.signalAll();
                return StopResult.CLOSED_IMMEDIATELY;
            }
            state = StreamingState.STOPPED;
            stateChanged.signalAll();
            return StopResult.STOPPING;
        } finally {
            lock.unlock();
        }
    }

    boolean markStopped() {
        lock.lock();
        try {
            if (!state.isTerminal()) {
                state = StreamingState.STOPPED;
                pausedAtNanos = 0L;
                stateChanged.signalAll();
                return true;
            }
            return false;
        } finally {
            lock.unlock();
        }
    }

    void markClosed() {
        lock.lock();
        try {
            state = StreamingState.CLOSED;
            pausedAtNanos = 0L;
            stateChanged.signalAll();
        } finally {
            lock.unlock();
        }
    }

    boolean awaitProducerActive() throws InterruptedException {
        lock.lock();
        try {
            while (state == StreamingState.PAUSED) {
                stateChanged.await();
            }
            return state.isActive();
        } finally {
            lock.unlock();
        }
    }

    WriterWaitOutcome awaitWriter(Duration heartbeatInterval, Duration maxPauseDuration) throws InterruptedException {
        long remainingNanos = heartbeatInterval.toNanos();
        long maxPauseNanos = maxPauseDuration.toNanos();
        lock.lock();
        try {
            while (state == StreamingState.PAUSED) {
                if (pausedAtNanos > 0L && (System.nanoTime() - pausedAtNanos) >= maxPauseNanos) {
                    return WriterWaitOutcome.PAUSE_EXPIRED;
                }
                if (remainingNanos <= 0) {
                    return WriterWaitOutcome.HEARTBEAT;
                }
                long timeUntilExpiry = maxPauseNanos - (System.nanoTime() - pausedAtNanos);
                long sleepNanos = Math.clamp(timeUntilExpiry, 1L, remainingNanos);
                long waited = sleepNanos - stateChanged.awaitNanos(sleepNanos);
                remainingNanos -= Math.max(0L, waited);
            }
            return state.isActive() ? WriterWaitOutcome.ACTIVE : WriterWaitOutcome.STOP;
        } finally {
            lock.unlock();
        }
    }

    enum TransitionResult {
        CHANGED, ALREADY_IN_STATE, REJECTED
    }

    enum StopResult {
        ALREADY_TERMINAL, CLOSED_IMMEDIATELY, STOPPING
    }

    enum WriterWaitOutcome {
        ACTIVE, HEARTBEAT, PAUSE_EXPIRED, STOP
    }
}
