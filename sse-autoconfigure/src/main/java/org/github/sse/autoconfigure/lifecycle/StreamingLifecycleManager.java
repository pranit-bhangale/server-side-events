package org.github.sse.autoconfigure.lifecycle;

import org.github.sse.core.engine.StreamingEngine;
import org.springframework.context.SmartLifecycle;

import java.time.Duration;
import java.util.Objects;

/**
 * Integrates {@link StreamingEngine} with Spring's graceful shutdown lifecycle so active SSE sessions
 * drain before the embedded web server terminates.
 */
public final class StreamingLifecycleManager implements SmartLifecycle {

    private static final System.Logger LOG = System.getLogger(StreamingLifecycleManager.class.getName());

    private final StreamingEngine engine;
    private final Duration shutdownTimeout;
    private volatile boolean running;

    public StreamingLifecycleManager(StreamingEngine engine) {
        this(engine, Duration.ofSeconds(10));
    }

    public StreamingLifecycleManager(StreamingEngine engine, Duration shutdownTimeout) {
        this.engine = Objects.requireNonNull(engine, "engine must not be null");
        this.shutdownTimeout = Objects.requireNonNull(shutdownTimeout, "shutdownTimeout must not be null");
        if (shutdownTimeout.isNegative()) {
            throw new IllegalArgumentException("shutdownTimeout must not be negative");
        }
    }

    @Override
    public void start() {
        engine.open();
        running = true;
    }

    @Override
    public void stop() {
        running = false;
        engine.shutdown();
        try {
            if (!engine.awaitTermination(shutdownTimeout)) {
                LOG.log(System.Logger.Level.WARNING,
                        "SSE graceful shutdown timed out after {0} with activeStreams={1}",
                        shutdownTimeout, engine.activeStreams());
            }
        } catch (InterruptedException ex) {
            Thread.currentThread().interrupt();
            LOG.log(System.Logger.Level.WARNING, "Interrupted while draining SSE streams during shutdown");
        }
    }

    @Override
    public boolean isRunning() {
        return running;
    }
}
