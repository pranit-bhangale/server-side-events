package org.github.sse.core.api;

import org.jspecify.annotations.Nullable;

import java.time.Duration;
import java.util.Objects;

/**
 * Immutable summary returned when an SSE streaming session reaches a terminal state.
 *
 * <p>Use {@link #builder(String, Outcome)} to construct instances with clear, validated fields.
 *
 * @param streamId unique identifier for the session
 * @param outcome  terminal outcome ({@link Outcome#COMPLETED}, {@link Outcome#FAILED}, or {@link Outcome#CANCELLED})
 * @param produced total items produced from the source
 * @param consumed total items successfully written to the output
 * @param duration total elapsed duration from session start to close
 * @param error    failure cause when {@code outcome == Outcome.FAILED}; otherwise {@code null}
 */
public record StreamResult(
        String streamId,
        Outcome outcome,
        long produced,
        long consumed,
        Duration duration,
        @Nullable Throwable error
) {
    /**
     * Validates invariants for a {@link StreamResult}.
     */
    public StreamResult {
        Objects.requireNonNull(streamId, "streamId must not be null");
        if (streamId.isBlank()) {
            throw new IllegalArgumentException("streamId must not be blank");
        }
        Objects.requireNonNull(outcome, "outcome must not be null");
        Objects.requireNonNull(duration, "duration must not be null");
        if (produced < 0 || consumed < 0) {
            throw new IllegalArgumentException("produced and consumed counts must not be negative");
        }
    }

    /**
     * Creates a new {@link Builder} initialized with the required {@code streamId} and {@code outcome}.
     *
     * @param streamId unique identifier of the finished stream
     * @param outcome  terminal outcome of the stream
     * @return a fresh builder instance
     */
    public static Builder builder(String streamId, Outcome outcome) {
        return new Builder(streamId, outcome);
    }

    /**
     * Fluent builder for {@link StreamResult}.
     */
    public static final class Builder {
        private final String streamId;
        private final Outcome outcome;
        private long produced;
        private long consumed;
        private Duration duration = Duration.ZERO;
        private @Nullable Throwable error;

        private Builder(String streamId, Outcome outcome) {
            this.streamId = Objects.requireNonNull(streamId, "streamId must not be null");
            this.outcome = Objects.requireNonNull(outcome, "outcome must not be null");
        }

        /**
         * Sets the total number of items produced from the source.
         */
        public Builder produced(long produced) {
            this.produced = produced;
            return this;
        }

        /**
         * Sets the total number of items written to the output.
         */
        public Builder consumed(long consumed) {
            this.consumed = consumed;
            return this;
        }

        /**
         * Sets the elapsed duration from session start to close.
         */
        public Builder duration(Duration duration) {
            this.duration = Objects.requireNonNull(duration, "duration must not be null");
            return this;
        }

        /**
         * Sets the optional failure cause (typically present when {@code outcome == Outcome.FAILED}).
         */
        public Builder error(@Nullable Throwable error) {
            this.error = error;
            return this;
        }

        /**
         * Builds and validates a new {@link StreamResult} instance.
         */
        public StreamResult build() {
            return new StreamResult(streamId, outcome, produced, consumed, duration, error);
        }
    }
}
