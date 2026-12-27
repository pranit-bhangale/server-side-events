package org.github.sse.example.model;

import org.github.sse.core.api.SseState;
import org.jspecify.annotations.Nullable;

import java.util.Objects;

/**
 * Response payload returned by stream control and inspection endpoints.
 *
 * @param streamId      unique stream identifier
 * @param action        requested operation or query name
 * @param success       whether the operation succeeded
 * @param state         current SSE lifecycle state when still registered
 * @param activeStreams total active streams managed by the engine
 */
public record StreamControlResponse(
        String streamId,
        String action,
        boolean success,
        @Nullable SseState state,
        int activeStreams
) {
    /**
     * Validates non-null fields on {@link StreamControlResponse}.
     */
    public StreamControlResponse {
        Objects.requireNonNull(streamId, "streamId must not be null");
        Objects.requireNonNull(action, "action must not be null");
    }

    /**
     * Creates a new fluent {@link Builder}.
     */
    public static Builder builder(String streamId, String action) {
        return new Builder(streamId, action);
    }

    /**
     * Fluent builder for {@link StreamControlResponse}.
     */
    public static final class Builder {
        private final String streamId;
        private final String action;
        private boolean success;
        private @Nullable SseState state;
        private int activeStreams;

        private Builder(String streamId, String action) {
            this.streamId = Objects.requireNonNull(streamId, "streamId must not be null");
            this.action = Objects.requireNonNull(action, "action must not be null");
        }

        public Builder success(boolean success) {
            this.success = success;
            return this;
        }

        public Builder state(@Nullable SseState state) {
            this.state = state;
            return this;
        }

        public Builder activeStreams(int activeStreams) {
            this.activeStreams = activeStreams;
            return this;
        }

        /**
         * Builds and validates a {@link StreamControlResponse} instance.
         */
        public StreamControlResponse build() {
            return new StreamControlResponse(streamId, action, success, state, activeStreams);
        }
    }
}
