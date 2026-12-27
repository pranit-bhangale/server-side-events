package org.github.sse.core.engine;

import java.io.IOException;

/**
 * Transport sink where SSE frames are written. Only the writer virtual thread invokes these methods.
 *
 * @param <E> encoded event type
 */
public interface StreamOutput<E> {

    void data(E event) throws IOException;

    void heartbeat() throws IOException;

    void done() throws IOException;

    void failed() throws IOException;

    void close();
}
