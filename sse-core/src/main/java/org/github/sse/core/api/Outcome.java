package org.github.sse.core.api;

/**
 * Terminal outcome of an SSE streaming session.
 */
public enum Outcome {
    /** Source exhausted cleanly and the terminal done frame was written. */
    COMPLETED,
    /** Source or writer encountered an unrecoverable error. */
    FAILED,
    /** Stream was stopped/ended or the client disconnected before completion. */
    CANCELLED
}
