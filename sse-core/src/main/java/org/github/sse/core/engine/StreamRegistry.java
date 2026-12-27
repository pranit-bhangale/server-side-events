package org.github.sse.core.engine;

import org.github.sse.core.api.SseState;
import org.jspecify.annotations.Nullable;

import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Thread-safe registry of active {@link SseEngine.Session} instances keyed by stream ID.
 */
public final class StreamRegistry {

    private final ConcurrentHashMap<String, SseEngine.Session<?, ?>> sessions = new ConcurrentHashMap<>();

    public void register(SseEngine.Session<?, ?> session) {
        Objects.requireNonNull(session, "session must not be null");
        sessions.put(session.streamId(), session);
    }

    public void remove(String streamId) {
        Objects.requireNonNull(streamId, "streamId must not be null");
        sessions.remove(streamId);
    }

    public @Nullable SseEngine.Session<?, ?> find(String streamId) {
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

    public Optional<SseState> state(String streamId) {
        var session = find(streamId);
        return session != null ? Optional.of(session.state()) : Optional.empty();
    }

    public int activeCount() {
        return sessions.size();
    }
}
