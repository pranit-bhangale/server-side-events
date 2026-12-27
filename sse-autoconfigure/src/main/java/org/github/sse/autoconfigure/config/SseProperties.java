package org.github.sse.autoconfigure.config;

import org.github.sse.core.api.Delivery;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.bind.DefaultValue;

import java.time.Duration;
import java.util.Objects;

/**
 * Configuration properties for the SSE SDK bound under {@code sse.*}.
 *
 * <p>Synchronous streaming is enabled by default. Set {@code sse.async-enabled=true} to allow
 * {@link org.github.sse.core.api.SseStreamer#streamAsync(org.github.sse.core.api.StreamRequest)}.
 *
 * <p>Use {@link #builder()} when constructing instances programmatically (for example in tests).
 *
 * @param enabled           master switch for SSE auto-configuration
 * @param asyncEnabled      enables asynchronous virtual-thread streaming via {@code streamAsync}
 * @param maxConnection     maximum number of concurrent SSE sessions
 * @param queueCapacity     per-session buffer capacity used in {@link Delivery#BUFFERED} mode
 * @param heartbeatInterval interval between keep-alive heartbeat comments when idle or paused
 * @param maxDuration       recommended maximum HTTP SSE connection lifetime
 * @param defaultMode       default delivery mode ({@link Delivery#BUFFERED} or {@link Delivery#STRICT})
 * @param events            customizable SSE control event names and payloads
 */
@ConfigurationProperties("sse")
public record SseProperties(
        @DefaultValue("true") boolean enabled,
        @DefaultValue("false") boolean asyncEnabled,
        @DefaultValue("1000") int maxConnection,
        @DefaultValue("256") int queueCapacity,
        @DefaultValue("15s") Duration heartbeatInterval,
        @DefaultValue("30m") Duration maxDuration,
        @DefaultValue("buffered") Delivery defaultMode,
        @DefaultValue Events events
) {
    /**
     * Validates configuration invariants and applies default event settings if omitted.
     */
    public SseProperties {
        if (maxConnection < 1 || queueCapacity < 1) {
            throw new IllegalArgumentException("sse.max-connection and sse.queue-capacity must be positive");
        }
        Objects.requireNonNull(heartbeatInterval, "sse.heartbeat-interval must not be null");
        Objects.requireNonNull(maxDuration, "sse.max-duration must not be null");
        if (!heartbeatInterval.isPositive() || !maxDuration.isPositive()) {
            throw new IllegalArgumentException("sse.heartbeat-interval and sse.max-duration must be positive");
        }
        Objects.requireNonNull(defaultMode, "sse.default-mode must not be null");
        events = (events != null) ? events : Events.defaults();
    }

    /**
     * Creates a new {@link Builder} pre-populated with SDK defaults.
     */
    public static Builder builder() {
        return new Builder();
    }

    /**
     * Fluent builder for {@link SseProperties}.
     */
    public static final class Builder {
        private boolean enabled = true;
        private boolean asyncEnabled = false;
        private int maxConnection = 1000;
        private int queueCapacity = 256;
        private Duration heartbeatInterval = Duration.ofSeconds(15);
        private Duration maxDuration = Duration.ofMinutes(30);
        private Delivery defaultMode = Delivery.BUFFERED;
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

        public Builder defaultMode(Delivery defaultMode) {
            this.defaultMode = Objects.requireNonNull(defaultMode, "defaultMode must not be null");
            return this;
        }

        public Builder events(Events events) {
            this.events = Objects.requireNonNull(events, "events must not be null");
            return this;
        }

        /**
         * Builds and validates a new {@link SseProperties} instance.
         */
        public SseProperties build() {
            return new SseProperties(
                    enabled, asyncEnabled, maxConnection, queueCapacity,
                    heartbeatInterval, maxDuration, defaultMode, events
            );
        }
    }

    /**
     * Customizable SSE control frame names and payloads.
     *
     * @param doneName         event name sent when the source completes cleanly
     * @param errorName        event name sent when the stream encounters an unrecoverable error
     * @param errorMessage     data payload sent with {@code errorName} (no internal exception details)
     * @param heartbeatComment SSE comment text sent during idle or paused intervals
     */
    public record Events(
            @DefaultValue("done") String doneName,
            @DefaultValue("stream-error") String errorName,
            @DefaultValue("stream failed") String errorMessage,
            @DefaultValue("hb") String heartbeatComment
    ) {
        /**
         * Validates that all SSE control event fields are non-null.
         */
        public Events {
            Objects.requireNonNull(doneName, "sse.events.done-name must not be null");
            Objects.requireNonNull(errorName, "sse.events.error-name must not be null");
            Objects.requireNonNull(errorMessage, "sse.events.error-message must not be null");
            Objects.requireNonNull(heartbeatComment, "sse.events.heartbeat-comment must not be null");
        }

        /**
         * Returns default {@link Events} values created via {@link #builder()}.
         */
        public static Events defaults() {
            return builder().build();
        }

        /**
         * Creates a new {@link Builder} pre-populated with default event names and messages.
         */
        public static Builder builder() {
            return new Builder();
        }

        /**
         * Fluent builder for {@link Events}.
         */
        public static final class Builder {
            private String doneName = "done";
            private String errorName = "stream-error";
            private String errorMessage = "stream failed";
            private String heartbeatComment = "hb";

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

            /**
             * Builds and validates a new {@link Events} instance.
             */
            public Events build() {
                return new Events(doneName, errorName, errorMessage, heartbeatComment);
            }
        }
    }
}
