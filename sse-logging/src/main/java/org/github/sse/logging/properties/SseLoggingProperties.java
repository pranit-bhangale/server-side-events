package org.github.sse.logging.properties;

import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.bind.DefaultValue;

import java.util.Objects;

/**
 * Configuration properties for opt-in AOP logging bound under {@code sse.logging.*}.
 *
 * <p>Disabled by default; set {@code sse.logging.enabled=true} to activate
 * {@link org.github.sse.logging.aspect.SseStreamLoggingAspect}.
 *
 * <p>Use {@link #builder()} when constructing instances programmatically.
 *
 * @param enabled    activates AOP interception when {@code true}
 * @param items      logs every produced and consumed item sequence number when {@code true}
 * @param logErrors  logs invocation and stream errors at WARN level when {@code true}
 * @param loggerName SLF4J logger name used for all AOP log entries
 */
@ConfigurationProperties("sse.logging")
public record SseLoggingProperties(
        @DefaultValue("false") boolean enabled,
        @DefaultValue("false") boolean items,
        @DefaultValue("true") boolean logErrors,
        @DefaultValue("sse.stream") String loggerName
) {
    /**
     * Validates that {@code loggerName} is non-null and non-blank.
     */
    public SseLoggingProperties {
        Objects.requireNonNull(loggerName, "sse.logging.logger-name must not be null");
        if (loggerName.isBlank()) {
            throw new IllegalArgumentException("sse.logging.logger-name must not be blank");
        }
    }

    /**
     * Creates a new {@link Builder} pre-populated with default logging settings.
     */
    public static Builder builder() {
        return new Builder();
    }

    /**
     * Fluent builder for {@link SseLoggingProperties}.
     */
    public static final class Builder {
        private boolean enabled = false;
        private boolean items = false;
        private boolean logErrors = true;
        private String loggerName = "sse.stream";

        private Builder() {
        }

        public Builder enabled(boolean enabled) {
            this.enabled = enabled;
            return this;
        }

        public Builder items(boolean items) {
            this.items = items;
            return this;
        }

        public Builder logErrors(boolean logErrors) {
            this.logErrors = logErrors;
            return this;
        }

        public Builder loggerName(String loggerName) {
            this.loggerName = Objects.requireNonNull(loggerName, "loggerName must not be null");
            return this;
        }

        /**
         * Builds and validates a new {@link SseLoggingProperties} instance.
         */
        public SseLoggingProperties build() {
            return new SseLoggingProperties(enabled, items, logErrors, loggerName);
        }
    }
}
