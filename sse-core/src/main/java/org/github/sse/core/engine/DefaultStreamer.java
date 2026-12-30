package org.github.sse.core.engine;

import org.github.sse.core.api.Delivery;
import org.github.sse.core.api.Outcome;
import org.github.sse.core.api.StreamRequest;
import org.github.sse.core.api.StreamResult;
import org.github.sse.core.api.Streamer;
import org.github.sse.core.api.StreamingFuture;
import org.github.sse.core.channel.StreamingChannelFactory;
import org.jspecify.annotations.Nullable;

import java.util.Objects;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Default {@link Streamer} facade backed by {@link StreamingEngine} and {@link StreamRegistry}.
 *
 * <p>Calling {@link #streamSync(Delivery)} or {@link #streamAsync(Delivery)} resolves and binds
 * that mode's {@link StreamingChannelFactory} and default {@link ModeParameter} to the returned stage.
 */
public class DefaultStreamer implements Streamer {

    private final StreamingEngine engine;
    private final StreamRegistry registry;
    private final boolean asyncEnabled;

    public DefaultStreamer(StreamingEngine engine, StreamRegistry registry) {
        this(engine, registry, false);
    }

    public DefaultStreamer(StreamingEngine engine, StreamRegistry registry, boolean asyncEnabled) {
        this.engine = Objects.requireNonNull(engine, "engine must not be null");
        this.registry = Objects.requireNonNull(registry, "registry must not be null");
        this.asyncEnabled = asyncEnabled;
    }

    @Override
    public SyncStreamStage streamSync(Delivery mode) {
        Objects.requireNonNull(mode, "mode must not be null");
        StreamingChannelFactory factory = engine.channelFactory(mode);
        ModeParameter defaults = engine.defaultParameters(mode);
        return new SyncStreamStage() {
            @Override
            public <T, E> StreamResult stream(StreamRequest<T, E> request) {
                return executeSync(mode, factory, defaults, request);
            }
        };
    }

    @Override
    public AsyncStreamStage streamAsync(Delivery mode) {
        Objects.requireNonNull(mode, "mode must not be null");
        if (!asyncEnabled) {
            throw new IllegalStateException("Async SSE streaming is disabled; enable via sse.async-enabled=true");
        }
        StreamingChannelFactory factory = engine.channelFactory(mode);
        ModeParameter defaults = engine.defaultParameters(mode);
        return new AsyncStreamStage() {
            @Override
            public <T, E> StreamingFuture stream(StreamRequest<T, E> request) {
                return executeAsync(mode, factory, defaults, request);
            }
        };
    }

    private <T, E> StreamingFuture executeAsync(
            Delivery mode, StreamingChannelFactory factory,
            ModeParameter defaults, StreamRequest<T, E> request
    ) {
        Objects.requireNonNull(request, "request must not be null");
        if (!asyncEnabled) {
            throw new IllegalStateException("Async SSE streaming is disabled; enable via sse.async-enabled=true");
        }
        StreamingSession<T, E> session = openSession(mode, factory, defaults, request);
        boolean ok = false;
        try {
            if (request.autoStart()) {
                session.start();
            }
            ok = true;
            return session.future();
        } finally {
            if (!ok) {
                registry.remove(session.streamId(), session);
                session.abort();
            }
        }
    }

    private <T, E> StreamResult executeSync(
            Delivery mode, StreamingChannelFactory factory,
            ModeParameter defaults, StreamRequest<T, E> request
    ) {
        Objects.requireNonNull(request, "request must not be null");
        StreamingSession<T, E> session = openSession(mode, factory, defaults, request);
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
                registry.remove(session.streamId(), session);
                session.abort();
            }
        }
    }

    private <T, E> StreamingSession<T, E> openSession(
            Delivery mode, StreamingChannelFactory factory,
            ModeParameter defaults, StreamRequest<T, E> request
    ) {
        ModeParameter resolved = resolveParameters(factory, defaults, request);
        String id = request.streamId();
        java.util.concurrent.atomic.AtomicReference<@Nullable StreamingSession<T, E>> sessionRef = new AtomicReference<>();
        StreamListener cleanupListener = new StreamListener() {
            @Override
            public void closed(Outcome outcome, long produced, long consumed) {
                StreamingSession<T, E> current = sessionRef.getAndSet(null);
                if (current != null) {
                    registry.remove(id, current);
                }
            }
        };
        StreamListener tracked = CompositeStreamListener.of(cleanupListener, request.listener());

        StreamingSession<T, E> session = engine.createSession(
                        id, request.opener(), request.mapper(),
                        request.onCancel(), request.output(),
                        tracked, mode, resolved)
                .orElseThrow(() -> new IllegalStateException("SSE engine at capacity; activeStreams=" + engine.activeStreams()));
        sessionRef.set(session);
        try {
            registry.register(session);
        } catch (RuntimeException ex) {
            session.abort();
            throw ex;
        }
        return session;
    }

    private static <T, E> ModeParameter resolveParameters(
            StreamingChannelFactory factory, ModeParameter defaults, StreamRequest<T, E> request
    ) {
        ModeParameter validated = factory.resolveParameters(defaults, request.queueCapacity());
        if (request.heartbeatInterval() == null && request.maxPauseDuration() == null && request.maxDuration() == null) {
            return validated;
        }
        ModeParameter.Builder builder = validated.toBuilder();
        if (request.heartbeatInterval() != null) {
            builder.heartbeatInterval(request.heartbeatInterval());
        }
        if (request.maxPauseDuration() != null) {
            builder.maxPauseDuration(request.maxPauseDuration());
        }
        if (request.maxDuration() != null) {
            builder.maxDuration(request.maxDuration());
        }
        return builder.build();
    }

    public boolean isAsyncEnabled() {
        return asyncEnabled;
    }
}
