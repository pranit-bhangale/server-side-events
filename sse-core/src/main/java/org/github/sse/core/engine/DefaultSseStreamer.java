package org.github.sse.core.engine;

import org.github.sse.core.api.Outcome;
import org.github.sse.core.api.SseFuture;
import org.github.sse.core.api.SseStreamer;
import org.github.sse.core.api.StreamRequest;
import org.github.sse.core.api.StreamResult;

import java.util.Objects;
import java.util.concurrent.ExecutionException;

/**
 * Default {@link SseStreamer} implementation backed by {@link SseEngine} and {@link StreamRegistry}.
 *
 * <p>Sync mode ({@link #streamSync(StreamRequest)}) is the default and always enabled.
 * Async mode ({@link #streamAsync(StreamRequest)}) executes on virtual threads and can be
 * toggled via {@code asyncEnabled} (default {@code false}).
 */
public class DefaultSseStreamer implements SseStreamer {

    private final SseEngine engine;
    private final StreamRegistry registry;
    private final boolean asyncEnabled;

    public DefaultSseStreamer(SseEngine engine, StreamRegistry registry) {
        this(engine, registry, false);
    }

    public DefaultSseStreamer(SseEngine engine, StreamRegistry registry, boolean asyncEnabled) {
        this.engine = Objects.requireNonNull(engine, "engine must not be null");
        this.registry = Objects.requireNonNull(registry, "registry must not be null");
        this.asyncEnabled = asyncEnabled;
    }

    @Override
    public <T, E> StreamResult streamSync(StreamRequest<T, E> request) {
        Objects.requireNonNull(request, "request must not be null");
        SseEngine.Session<T, E> session = openSession(request);
        boolean started = false;
        try {
            session.start();
            started = true;
            return session.future().get();
        } catch (InterruptedException ex) {
            Thread.currentThread().interrupt();
            session.end();
            return session.future().join();
        } catch (ExecutionException ex) {
            session.end();
            Throwable cause = (ex.getCause() != null) ? ex.getCause() : ex;
            throw new IllegalStateException("SSE sync stream failed for streamId=" + request.streamId(), cause);
        } finally {
            if (!started) {
                registry.remove(session.streamId());
                session.abort();
            }
        }
    }

    @Override
    public <T, E> SseFuture streamAsync(StreamRequest<T, E> request) {
        Objects.requireNonNull(request, "request must not be null");
        if (!asyncEnabled) {
            throw new IllegalStateException("Async SSE streaming is disabled; enable via sse.async-enabled=true");
        }
        SseEngine.Session<T, E> session = openSession(request);
        boolean ok = false;
        try {
            if (request.autoStart()) {
                session.start();
            }
            ok = true;
            return session.future();
        } finally {
            if (!ok) {
                registry.remove(session.streamId());
                session.abort();
            }
        }
    }

    public boolean isAsyncEnabled() {
        return asyncEnabled;
    }

    private <T, E> SseEngine.Session<T, E> openSession(StreamRequest<T, E> request) {
        StreamListener delegate = request.listener();
        String id = request.streamId();
        StreamListener tracked = new StreamListener() {
            @Override
            public void opened() {
                delegate.opened();
            }

            @Override
            public void produced(long seq) {
                delegate.produced(seq);
            }

            @Override
            public void consumed(long seq) {
                delegate.consumed(seq);
            }

            @Override
            public void paused() {
                delegate.paused();
            }

            @Override
            public void resumed() {
                delegate.resumed();
            }

            @Override
            public void closed(Outcome outcome, long produced, long consumed) {
                registry.remove(id);
                delegate.closed(outcome, produced, consumed);
            }
        };

        SseEngine.Session<T, E> session = engine.newSession(
                id,
                request.opener(),
                request.mapper(),
                request.onCancel(),
                request.output(),
                tracked,
                request.delivery()
        );
        if (session == null) {
            throw new IllegalStateException("SSE engine at capacity; activeStreams=" + engine.activeStreams());
        }
        registry.register(session);
        return session;
    }
}
