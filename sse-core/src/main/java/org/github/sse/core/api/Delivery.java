package org.github.sse.core.api;

/**
 * Backpressure delivery mode for an SSE session.
 */
public enum Delivery {
    /** Producer may run up to {@code queueCapacity} items ahead of the writer. */
    BUFFERED,
    /** Lockstep window of 1: produce, consume, produce, consume. */
    STRICT
}
