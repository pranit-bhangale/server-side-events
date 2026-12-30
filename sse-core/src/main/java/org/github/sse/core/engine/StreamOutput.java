package org.github.sse.core.engine;

import org.github.sse.core.api.StreamingState;

import java.io.IOException;

/**
 * Transport sink where SSE frames are written. Only the writer virtual thread invokes these methods.
 *
 * @param <E> encoded event type
 */
public interface StreamOutput<E> {

    /** Optional hook invoked once when the writer thread starts. */
    default void opened() throws IOException {
    }

    /** Optional hook invoked when session state changes (e.g. {@link StreamingState#PAUSED}, {@link StreamingState#RESUMED}). */
    default void stateChanged(StreamingState state) throws IOException {
    }

    void data(E event) throws IOException;

    void heartbeat() throws IOException;

    void done() throws IOException;

    void failed() throws IOException;

    void close();
}
