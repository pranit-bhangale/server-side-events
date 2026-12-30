package org.github.sse.autoconfigure.configuration;

import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.bind.DefaultValue;

import java.util.Objects;

/**
 * Configuration properties for opt-in AOP logging bound under {@code sse.logging.*}.
 *
 * <p>Disabled by default; set {@code sse.logging.enabled=true} to activate
 * {@code StreamingLoggingAspect}.
 */
@ConfigurationProperties("sse.logging")
public record LoggingProperties(
        @DefaultValue("false") boolean enabled,
        @DefaultValue("false") boolean items,
        @DefaultValue("true") boolean logErrors,
        @DefaultValue("sse.stream") String loggerName
) {
    public LoggingProperties {
        Objects.requireNonNull(loggerName, "sse.logging.logger-name must not be null");
        if (loggerName.isBlank()) {
            throw new IllegalArgumentException("sse.logging.logger-name must not be blank");
        }
    }

    public static Builder builder() {
        return new Builder();
    }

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

        public LoggingProperties build() {
            return new LoggingProperties(enabled, items, logErrors, loggerName);
        }
    }
}
