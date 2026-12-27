package org.github.sse.autoconfigure.lifecycle;

import org.github.sse.core.engine.SseEngine;
import org.springframework.context.SmartLifecycle;

import java.util.Objects;

/**
 * Integrates {@link SseEngine} with Spring's graceful shutdown lifecycle so active SSE sessions
 * stop before the embedded web server terminates.
 */
public final class SseLifecycleManager implements SmartLifecycle {

    private final SseEngine engine;
    private volatile boolean running;

    /**
     * Creates a lifecycle manager controlling the provided {@link SseEngine}.
     *
     * @param engine SSE engine instance to open on startup and shut down on stop
     */
    public SseLifecycleManager(SseEngine engine) {
        this.engine = Objects.requireNonNull(engine, "engine must not be null");
    }

    @Override
    public void start() {
        engine.open();
        running = true;
    }

    @Override
    public void stop() {
        engine.shutdown();
        running = false;
    }

    @Override
    public boolean isRunning() {
        return running;
    }
}
