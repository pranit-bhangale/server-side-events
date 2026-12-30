package org.github.sse.core.engine;

import java.time.Duration;
import java.util.Objects;

/**
 * Immutable runtime limits attached to a single {@link StreamingSession} for its chosen delivery mode.
 */
public record ModeParameter(
        int queueCapacity,
        Duration heartbeatInterval,
        Duration maxPauseDuration,
        Duration maxDuration
) {
    public ModeParameter {
        if (queueCapacity < 1) {
            throw new IllegalArgumentException("queueCapacity must be at least 1, got " + queueCapacity);
        }
        Objects.requireNonNull(heartbeatInterval, "heartbeatInterval must not be null");
        if (!heartbeatInterval.isPositive()) {
            throw new IllegalArgumentException("heartbeatInterval must be positive");
        }
        Objects.requireNonNull(maxPauseDuration, "maxPauseDuration must not be null");
        if (!maxPauseDuration.isPositive()) {
            throw new IllegalArgumentException("maxPauseDuration must be positive");
        }
        Objects.requireNonNull(maxDuration, "maxDuration must not be null");
        if (!maxDuration.isPositive()) {
            throw new IllegalArgumentException("maxDuration must be positive");
        }
    }

    public static Builder builder() {
        return new Builder();
    }

    public Builder toBuilder() {
        return new Builder()
                .queueCapacity(queueCapacity)
                .heartbeatInterval(heartbeatInterval)
                .maxPauseDuration(maxPauseDuration)
                .maxDuration(maxDuration);
    }

    public static final class Builder {
        private int queueCapacity = 1;
        private Duration heartbeatInterval = Duration.ofSeconds(15);
        private Duration maxPauseDuration = Duration.ofMinutes(5);
        private Duration maxDuration = Duration.ofMinutes(30);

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

        public Builder maxPauseDuration(Duration maxPauseDuration) {
            this.maxPauseDuration = Objects.requireNonNull(maxPauseDuration, "maxPauseDuration must not be null");
            return this;
        }

        public Builder maxDuration(Duration maxDuration) {
            this.maxDuration = Objects.requireNonNull(maxDuration, "maxDuration must not be null");
            return this;
        }

        public ModeParameter build() {
            return new ModeParameter(queueCapacity, heartbeatInterval, maxPauseDuration, maxDuration);
        }
    }
}
