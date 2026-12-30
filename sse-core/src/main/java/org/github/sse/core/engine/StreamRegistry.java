package org.github.sse.core.engine;

import org.github.sse.core.api.StreamingState;
import org.jspecify.annotations.Nullable;

import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Thread-safe registry of active {@link StreamingSession} instances keyed by stream ID.
 *
 * <p>Rejects duplicate active stream IDs and uses conditional 2-arg removal so a closing session
 * can never accidentally evict a newer session reusing the same ID.
 */
public final class StreamRegistry {

    private final ConcurrentHashMap<String, StreamingSession<?, ?>> sessions = new ConcurrentHashMap<>();

    public void register(StreamingSession<?, ?> session) {
        Objects.requireNonNull(session, "session must not be null");
        String id = session.streamId();
        StreamingSession<?, ?> existing = sessions.putIfAbsent(id, session);
        if (existing != null) {
            throw new IllegalStateException("Active SSE stream already registered for streamId=" + id);
        }
    }

    public void remove(String streamId) {
        Objects.requireNonNull(streamId, "streamId must not be null");
        sessions.remove(streamId);
    }

    public boolean remove(String streamId, StreamingSession<?, ?> session) {
        Objects.requireNonNull(streamId, "streamId must not be null");
        Objects.requireNonNull(session, "session must not be null");
        return sessions.remove(streamId, session);
    }

    public @Nullable StreamingSession<?, ?> find(String streamId) {
        Objects.requireNonNull(streamId, "streamId must not be null");
        return sessions.get(streamId);
    }

    public boolean pause(String streamId) {
        var session = find(streamId);
        return session != null && session.pause();
    }

    public boolean resume(String streamId) {
        var session = find(streamId);
        return session != null && session.resume();
    }

    public boolean end(String streamId) {
        var session = find(streamId);
        return session != null && session.end();
    }

    public Optional<StreamingState> state(String streamId) {
        var session = find(streamId);
        return session != null ? Optional.of(session.state()) : Optional.empty();
    }

    public int activeCount() {
        return sessions.size();
    }
}
