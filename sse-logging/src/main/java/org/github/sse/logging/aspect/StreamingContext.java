package org.github.sse.logging.aspect;

import org.github.sse.logging.annotation.Streaming;
import org.jspecify.annotations.Nullable;

import java.util.Objects;

/**
 * Virtual-thread-safe {@link ScopedValue} carrier for {@code @StreamLog} metadata.
 */
final class StreamingContext {

    static final ScopedValue<Metadata> CURRENT = ScopedValue.newInstance();

    private StreamingContext() {
    }

    static @Nullable Metadata current() {
        return CURRENT.isBound() ? CURRENT.get() : null;
    }

    /**
     * Scoped metadata extracted from {@link Streaming}.
     *
     * @param name  logical stream name used in log entries
     * @param items whether to log per-item sequence numbers
     */
    record Metadata(String name, boolean items) {
        Metadata {
            Objects.requireNonNull(name, "name must not be null");
        }

        static Builder builder(String name) {
            return new Builder(name);
        }

        static final class Builder {
            private final String name;
            private boolean items;

            private Builder(String name) {
                this.name = Objects.requireNonNull(name, "name must not be null");
            }

            Builder items(boolean items) {
                this.items = items;
                return this;
            }

            Metadata build() {
                return new Metadata(name, items);
            }
        }
    }
}
