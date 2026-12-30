package org.github.sse.core.engine;

import org.github.sse.core.api.Outcome;

/**
 * Observes SSE session lifecycle events. Implementations must be fast and non-blocking.
 */
public interface StreamListener {

    StreamListener NONE = new StreamListener() {
    };

    default void opened() {
    }

    default void produced(long seq) {
    }

    default void consumed(long seq) {
    }

    default void paused() {
    }

    default void resumed() {
    }

    default void stopped() {
    }

    default void closed(Outcome outcome, long produced, long consumed) {
    }
}
