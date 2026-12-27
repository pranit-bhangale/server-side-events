package org.github.sse.autoconfigure.web;

import org.github.sse.autoconfigure.config.SseProperties;
import org.github.sse.core.engine.StreamOutput;
import org.springframework.web.servlet.mvc.method.annotation.SseEmitter;
import org.springframework.web.servlet.mvc.method.annotation.SseEmitter.SseEventBuilder;

import java.io.IOException;
import java.util.Objects;

/**
 * Spring MVC {@link SseEmitter} adapter implementing {@link StreamOutput}.
 *
 * <p>Use {@link #builder(SseEmitter)} to construct instances with custom control event names.
 *
 * @param emitter Spring MVC emitter receiving formatted SSE frames
 * @param events  control frame names and payloads (done, error, heartbeat)
 */
public record EmitterOutput(
        SseEmitter emitter,
        SseProperties.Events events
) implements StreamOutput<SseEventBuilder> {

    /**
     * Validates that both {@code emitter} and {@code events} are non-null.
     */
    public EmitterOutput {
        Objects.requireNonNull(emitter, "emitter must not be null");
        Objects.requireNonNull(events, "events must not be null");
    }

    /**
     * Creates a new {@link Builder} initialized with the required {@link SseEmitter}.
     */
    public static Builder builder(SseEmitter emitter) {
        return new Builder(emitter);
    }

    @Override
    public void data(SseEventBuilder event) throws IOException {
        Objects.requireNonNull(event, "event must not be null");
        emitter.send(event);
    }

    @Override
    public void heartbeat() throws IOException {
        emitter.send(SseEmitter.event().comment(events.heartbeatComment()));
    }

    @Override
    public void done() throws IOException {
        emitter.send(SseEmitter.event().name(events.doneName()).data(""));
    }

    @Override
    public void failed() throws IOException {
        emitter.send(SseEmitter.event().name(events.errorName()).data(events.errorMessage()));
    }

    @Override
    public void close() {
        safeComplete(emitter);
    }

    /**
     * Completes an {@link SseEmitter}, ignoring {@link IllegalStateException} when already closed.
     */
    public static void safeComplete(SseEmitter emitter) {
        Objects.requireNonNull(emitter, "emitter must not be null");
        try {
            emitter.complete();
        } catch (IllegalStateException ignored) {
            // Already completed by the servlet container.
        }
    }

    /**
     * Fluent builder for {@link EmitterOutput}.
     */
    public static final class Builder {
        private final SseEmitter emitter;
        private SseProperties.Events events = SseProperties.Events.defaults();

        private Builder(SseEmitter emitter) {
            this.emitter = Objects.requireNonNull(emitter, "emitter must not be null");
        }

        /**
         * Configures custom SSE control frame names and payloads.
         */
        public Builder events(SseProperties.Events events) {
            this.events = Objects.requireNonNull(events, "events must not be null");
            return this;
        }

        /**
         * Builds and validates a new {@link EmitterOutput} instance.
         */
        public EmitterOutput build() {
            return new EmitterOutput(emitter, events);
        }
    }
}
