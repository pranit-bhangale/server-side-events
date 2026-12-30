package org.github.sse.autoconfigure.configuration;

import org.github.sse.core.api.Delivery;
import org.github.sse.core.engine.ModeParameter;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.bind.DefaultValue;

import java.time.Duration;
import java.util.Objects;

/**
 * Configuration properties for the SSE SDK bound under {@code sse.*}.
 *
 * <p>There is intentionally no global {@code default-mode}: callers choose {@link Delivery#STRICT}
 * or {@link Delivery#BUFFERED} explicitly via the fluent {@code SseStreamer} API.
 */
@ConfigurationProperties("sse")
public record StreamingProperties(
        @DefaultValue("true") boolean enabled,
        @DefaultValue("false") boolean asyncEnabled,
        @DefaultValue("1000") int maxConnection,
        @DefaultValue("10s") Duration shutdownTimeout,
        @DefaultValue StrictConfig strict,
        @DefaultValue BufferedConfig buffered,
        @DefaultValue Events events
) {
    public StreamingProperties {
        if (maxConnection < 1) {
            throw new IllegalArgumentException("sse.max-connection must be at least 1");
        }
        Objects.requireNonNull(shutdownTimeout, "sse.shutdown-timeout must not be null");
        if (shutdownTimeout.isNegative()) {
            throw new IllegalArgumentException("sse.shutdown-timeout must not be negative");
        }
    }

    /** Returns the immutable configuration bound to the given {@link Delivery} mode. */
    public ModeSettings forMode(Delivery mode) {
        Objects.requireNonNull(mode, "mode must not be null");
        return switch (mode) {
            case STRICT -> strict;
            case BUFFERED -> buffered;
        };
    }

    /** Converts the configuration for {@code mode} into a core {@link ModeParameter}. */
    public ModeParameter toModeParameter(Delivery mode) {
        ModeSettings settings = forMode(mode);
        return ModeParameter.builder()
                .queueCapacity(settings.queueCapacity())
                .heartbeatInterval(settings.heartbeatInterval())
                .maxPauseDuration(settings.maxPauseDuration())
                .maxDuration(settings.maxDuration())
                .build();
    }

    public static Builder builder() {
        return new Builder();
    }

    private static void validateDurations(
            String prefix,
            Duration heartbeatInterval,
            Duration maxDuration,
            Duration maxPauseDuration
    ) {
        Objects.requireNonNull(heartbeatInterval, prefix + ".heartbeat-interval must not be null");
        Objects.requireNonNull(maxDuration, prefix + ".max-duration must not be null");
        Objects.requireNonNull(maxPauseDuration, prefix + ".max-pause-duration must not be null");
        if (!heartbeatInterval.isPositive()) {
            throw new IllegalArgumentException(prefix + ".heartbeat-interval must be positive");
        }
        if (!maxDuration.isPositive()) {
            throw new IllegalArgumentException(prefix + ".max-duration must be positive");
        }
        if (!maxPauseDuration.isPositive()) {
            throw new IllegalArgumentException(prefix + ".max-pause-duration must be positive");
        }
    }

    /** Shared sealed view over mode-specific runtime limits. */
    public sealed interface ModeSettings permits StrictConfig, BufferedConfig {
        int queueCapacity();

        Duration heartbeatInterval();

        Duration maxDuration();

        Duration maxPauseDuration();
    }

    /**
     * Configuration for {@link Delivery#STRICT}. {@code queueCapacity} must always be {@code 1};
     * any other value fails fast with {@link IllegalArgumentException}.
     */
    public record StrictConfig(
            @DefaultValue("1") int queueCapacity,
            @DefaultValue("15s") Duration heartbeatInterval,
            @DefaultValue("30m") Duration maxDuration,
            @DefaultValue("5m") Duration maxPauseDuration
    ) implements ModeSettings {
        public StrictConfig {
            if (queueCapacity != 1) {
                throw new IllegalArgumentException(
                        "sse.strict.queue-capacity must be 1, got " + queueCapacity
                );
            }
            validateDurations("sse.strict", heartbeatInterval, maxDuration, maxPauseDuration);
        }

        public static StrictConfig defaults() {
            return builder().build();
        }

        public static Builder builder() {
            return new Builder();
        }

        public static final class Builder {
            private int queueCapacity = 1;
            private Duration heartbeatInterval = Duration.ofSeconds(15);
            private Duration maxDuration = Duration.ofMinutes(30);
            private Duration maxPauseDuration = Duration.ofMinutes(5);

            private Builder() {
            }

            public Builder queueCapacity(int queueCapacity) {
                this.queueCapacity = queueCapacity;
                return this;
            }

            public Builder heartbeatInterval(Duration heartbeatInterval) {
                this.heartbeatInterval = Objects.requireNonNull(heartbeatInterval, "heartbeatInterval must not be null");
                return this;
            }

            public Builder maxDuration(Duration maxDuration) {
                this.maxDuration = Objects.requireNonNull(maxDuration, "maxDuration must not be null");
                return this;
            }

            public Builder maxPauseDuration(Duration maxPauseDuration) {
                this.maxPauseDuration = Objects.requireNonNull(maxPauseDuration, "maxPauseDuration must not be null");
                return this;
            }

            public StrictConfig build() {
                return new StrictConfig(queueCapacity, heartbeatInterval, maxDuration, maxPauseDuration);
            }
        }
    }

    /**
     * Configuration for {@link Delivery#BUFFERED}. Default {@code queueCapacity} is {@code 256}.
     */
    public record BufferedConfig(
            @DefaultValue("256") int queueCapacity,
            @DefaultValue("15s") Duration heartbeatInterval,
            @DefaultValue("30m") Duration maxDuration,
            @DefaultValue("5m") Duration maxPauseDuration
    ) implements ModeSettings {
        public BufferedConfig {
            if (queueCapacity < 1) {
                throw new IllegalArgumentException(
                        "sse.buffered.queue-capacity must be at least 1, got " + queueCapacity
                );
            }
            validateDurations("sse.buffered", heartbeatInterval, maxDuration, maxPauseDuration);
        }

        public static BufferedConfig defaults() {
            return builder().build();
        }

        public static Builder builder() {
            return new Builder();
        }

        public static final class Builder {
            private int queueCapacity = 256;
            private Duration heartbeatInterval = Duration.ofSeconds(15);
            private Duration maxDuration = Duration.ofMinutes(30);
            private Duration maxPauseDuration = Duration.ofMinutes(5);

            private Builder() {
            }

            public Builder queueCapacity(int queueCapacity) {
                this.queueCapacity = queueCapacity;
                return this;
            }

            public Builder heartbeatInterval(Duration heartbeatInterval) {
                this.heartbeatInterval = Objects.requireNonNull(heartbeatInterval, "heartbeatInterval must not be null");
                return this;
            }

            public Builder maxDuration(Duration maxDuration) {
                this.maxDuration = Objects.requireNonNull(maxDuration, "maxDuration must not be null");
                return this;
            }

            public Builder maxPauseDuration(Duration maxPauseDuration) {
                this.maxPauseDuration = Objects.requireNonNull(maxPauseDuration, "maxPauseDuration must not be null");
                return this;
            }

            public BufferedConfig build() {
                return new BufferedConfig(queueCapacity, heartbeatInterval, maxDuration, maxPauseDuration);
            }
        }
    }

    /**
     * YAML-configurable SSE control frame names, payloads, and state event emission toggle.
     */
    public record Events(
            @DefaultValue("done") String doneName,
            @DefaultValue("stream-error") String errorName,
            @DefaultValue("stream failed") String errorMessage,
            @DefaultValue("hb") String heartbeatComment,
            @DefaultValue("stream-state") String stateName,
            @DefaultValue("false") boolean emitStateEvents
    ) {
        public Events {
            Objects.requireNonNull(doneName, "sse.events.done-name must not be null");
            Objects.requireNonNull(errorName, "sse.events.error-name must not be null");
            Objects.requireNonNull(errorMessage, "sse.events.error-message must not be null");
            Objects.requireNonNull(heartbeatComment, "sse.events.heartbeat-comment must not be null");
            Objects.requireNonNull(stateName, "sse.events.state-name must not be null");
        }

        public static Events defaults() {
            return builder().build();
        }

        public static Builder builder() {
            return new Builder();
        }

        public static final class Builder {
            private String doneName = "done";
            private String errorName = "stream-error";
            private String errorMessage = "stream failed";
            private String heartbeatComment = "hb";
            private String stateName = "stream-state";
            private boolean emitStateEvents = false;

            private Builder() {
            }

            public Builder doneName(String doneName) {
                this.doneName = Objects.requireNonNull(doneName, "doneName must not be null");
                return this;
            }

            public Builder errorName(String errorName) {
                this.errorName = Objects.requireNonNull(errorName, "errorName must not be null");
                return this;
            }

            public Builder errorMessage(String errorMessage) {
                this.errorMessage = Objects.requireNonNull(errorMessage, "errorMessage must not be null");
                return this;
            }

            public Builder heartbeatComment(String heartbeatComment) {
                this.heartbeatComment = Objects.requireNonNull(heartbeatComment, "heartbeatComment must not be null");
                return this;
            }

            public Builder stateName(String stateName) {
                this.stateName = Objects.requireNonNull(stateName, "stateName must not be null");
                return this;
            }

            public Builder emitStateEvents(boolean emitStateEvents) {
                this.emitStateEvents = emitStateEvents;
                return this;
            }

            public Events build() {
                return new Events(doneName, errorName, errorMessage, heartbeatComment, stateName, emitStateEvents);
            }
        }
    }

    public static final class Builder {
        private boolean enabled = true;
        private boolean asyncEnabled = false;
        private int maxConnection = 1000;
        private Duration shutdownTimeout = Duration.ofSeconds(10);
        private StrictConfig strict = StrictConfig.defaults();
        private BufferedConfig buffered = BufferedConfig.defaults();
        private Events events = Events.defaults();

        private Builder() {
        }

        public Builder enabled(boolean enabled) {
            this.enabled = enabled;
            return this;
        }

        public Builder asyncEnabled(boolean asyncEnabled) {
            this.asyncEnabled = asyncEnabled;
            return this;
        }

        public Builder maxConnection(int maxConnection) {
            this.maxConnection = maxConnection;
            return this;
        }

        public Builder shutdownTimeout(Duration shutdownTimeout) {
            this.shutdownTimeout = Objects.requireNonNull(shutdownTimeout, "shutdownTimeout must not be null");
            return this;
        }

        public Builder strict(StrictConfig strict) {
            this.strict = Objects.requireNonNull(strict, "strict must not be null");
            return this;
        }

        public Builder buffered(BufferedConfig buffered) {
            this.buffered = Objects.requireNonNull(buffered, "buffered must not be null");
            return this;
        }

        public Builder events(Events events) {
            this.events = Objects.requireNonNull(events, "events must not be null");
            return this;
        }

        public StreamingProperties build() {
            return new StreamingProperties(enabled, asyncEnabled, maxConnection, shutdownTimeout, strict, buffered, events);
        }
    }
}
