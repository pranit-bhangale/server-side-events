package org.github.sse.autoconfigure.web;

import org.github.sse.autoconfigure.configuration.StreamingProperties;
import org.github.sse.core.api.StreamingState;
import org.github.sse.core.engine.StreamOutput;
import org.springframework.web.servlet.mvc.method.annotation.SseEmitter;
import org.springframework.web.servlet.mvc.method.annotation.SseEmitter.SseEventBuilder;

import java.io.IOException;
import java.util.Objects;

/**
 * Spring MVC {@link SseEmitter} adapter implementing {@link StreamOutput} with YAML-configured
 * control event names and optional state-change event emission.
 */
public record EmitterOutput(
        SseEmitter emitter,
        StreamingProperties.Events events
) implements StreamOutput<SseEventBuilder> {

    public EmitterOutput {
        Objects.requireNonNull(emitter, "emitter must not be null");
        Objects.requireNonNull(events, "events must not be null");
    }

    public static Builder builder(SseEmitter emitter) {
        return new Builder(emitter);
    }

    @Override
    public void opened() throws IOException {
        stateChanged(StreamingState.RUNNING);
    }

    @Override
    public void stateChanged(StreamingState state) throws IOException {
        if (events.emitStateEvents()) {
            emitter.send(SseEmitter.event().name(events.stateName()).data(state.name()));
        }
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

    public static void safeComplete(SseEmitter emitter) {
        Objects.requireNonNull(emitter, "emitter must not be null");
        try {
            emitter.complete();
        } catch (IllegalStateException ignored) {
            // Already completed by the servlet container.
        }
    }

    public static final class Builder {
        private final SseEmitter emitter;
        private StreamingProperties.Events events = StreamingProperties.Events.defaults();

        private Builder(SseEmitter emitter) {
            this.emitter = Objects.requireNonNull(emitter, "emitter must not be null");
        }

        public Builder events(StreamingProperties.Events events) {
            this.events = Objects.requireNonNull(events, "events must not be null");
            return this;
        }

        public EmitterOutput build() {
            return new EmitterOutput(emitter, events);
        }
    }
}
