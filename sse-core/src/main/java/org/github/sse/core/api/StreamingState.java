package org.github.sse.core.api;

/**
 * Lifecycle state of an SSE streaming session.
 */
public enum StreamingState {
    /** Session created, {@code start()} has not been called yet. */
    READY,
    /** Session has started and is actively reading from the source and writing SSE frames. */
    RUNNING,
    /** Session is paused; reading and writing are suspended while heartbeats continue. */
    PAUSED,
    /** Session was resumed from {@link #PAUSED} and is actively streaming remaining items in order. */
    RESUMED,
    /** Terminal stop has been requested and worker virtual threads are shutting down. */
    STOPPED,
    /** Both worker virtual threads have exited and all resources/permits have been released. */
    CLOSED;

    public boolean isActive() {
        return this == RUNNING || this == RESUMED;
    }

    public boolean canStart() {
        return this == READY;
    }

    public boolean canPause() {
        return this == RUNNING || this == RESUMED || this == READY;
    }

    public boolean canResume() {
        return this == PAUSED;
    }

    public boolean canStop() {
        return this == READY || this == RUNNING || this == PAUSED || this == RESUMED;
    }

    public boolean isTerminal() {
        return this == STOPPED || this == CLOSED;
    }
}
