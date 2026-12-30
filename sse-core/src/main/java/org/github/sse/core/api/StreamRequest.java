package org.github.sse.core.api;

import io.spring.streamsource.Source;
import org.github.sse.core.engine.StreamListener;
import org.github.sse.core.engine.StreamOutput;
import org.jspecify.annotations.Nullable;

import java.time.Duration;
import java.util.Objects;
import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.function.Function;

/**
 * Immutable specification for an SSE stream executed via {@link Streamer}.
 *
 * <p>Optional per-request overrides ({@code queueCapacity}, {@code heartbeatInterval},
 * {@code maxPauseDuration}, {@code maxDuration}) take precedence over configured mode defaults.
 *
 * @param streamId          unique stream identifier (generated when omitted)
 * @param opener            opens the {@link Source}; invoked and closed on the producer virtual thread
 * @param mapper            converts each non-null source item into a transport event; must not return {@code null}
 * @param output            destination sink written exclusively by the writer virtual thread
 * @param onCancel          idempotent callback invoked at most once when stopped before completion
 * @param listener          lifecycle observer
 * @param autoStart         whether {@code streamAsync} starts immediately
 * @param queueCapacity     optional bounded buffer override (must be {@code 1} for {@link Delivery#STRICT})
 * @param heartbeatInterval optional per-stream heartbeat interval override
 * @param maxPauseDuration  optional per-stream maximum paused duration override
 * @param maxDuration       optional per-stream total lifetime override
 * @param <T>               source item type
 * @param <E>               encoded event type
 */
public record StreamRequest<T, E>(
        String streamId,
        Callable<? extends Source<T>> opener,
        Function<? super T, ? extends E> mapper,
        StreamOutput<E> output,
        Runnable onCancel,
        StreamListener listener,
        boolean autoStart,
        @Nullable Integer queueCapacity,
        @Nullable Duration heartbeatInterval,
        @Nullable Duration maxPauseDuration,
        @Nullable Duration maxDuration
) {
    /** Stateless singleton no-op cancel callback. */
    public static final Runnable NO_OP_CANCEL = () -> {
    };

    public StreamRequest {
        Objects.requireNonNull(streamId, "streamId must not be null");
        if (streamId.isBlank()) {
            throw new IllegalArgumentException("streamId must not be blank");
        }
        Objects.requireNonNull(opener, "opener must not be null");
        Objects.requireNonNull(mapper, "mapper must not be null");
        Objects.requireNonNull(output, "output must not be null");
        Objects.requireNonNull(onCancel, "onCancel must not be null");
        Objects.requireNonNull(listener, "listener must not be null");
        if (queueCapacity != null && queueCapacity < 1) {
            throw new IllegalArgumentException("queueCapacity must be at least 1, got " + queueCapacity);
        }
        if (heartbeatInterval != null && !heartbeatInterval.isPositive()) {
            throw new IllegalArgumentException("heartbeatInterval must be positive");
        }
        if (maxPauseDuration != null && !maxPauseDuration.isPositive()) {
            throw new IllegalArgumentException("maxPauseDuration must be positive");
        }
        if (maxDuration != null && !maxDuration.isPositive()) {
            throw new IllegalArgumentException("maxDuration must be positive");
        }
    }

    public static <T, E> StreamRequest<T, E> of(
            Callable<? extends Source<T>> opener,
            Function<? super T, ? extends E> mapper,
            StreamOutput<E> output
    ) {
        return builder(opener, mapper, output).build();
    }

    public static <T, E> Builder<T, E> builder(
            Callable<? extends Source<T>> opener,
            Function<? super T, ? extends E> mapper,
            StreamOutput<E> output
    ) {
        return new Builder<>(opener, mapper, output);
    }

    public Builder<T, E> toBuilder() {
        return new Builder<>(opener, mapper, output)
                .streamId(streamId)
                .onCancel(onCancel)
                .listener(listener)
                .autoStart(autoStart)
                .queueCapacity(queueCapacity)
                .heartbeatInterval(heartbeatInterval)
                .maxPauseDuration(maxPauseDuration)
                .maxDuration(maxDuration);
    }

    public static final class Builder<T, E> {
        private final Callable<? extends Source<T>> opener;
        private final Function<? super T, ? extends E> mapper;
        private final StreamOutput<E> output;
        private @Nullable String streamId;
        private Runnable onCancel = NO_OP_CANCEL;
        private StreamListener listener = StreamListener.NONE;
        private boolean autoStart = true;
        private @Nullable Integer queueCapacity;
        private @Nullable Duration heartbeatInterval;
        private @Nullable Duration maxPauseDuration;
        private @Nullable Duration maxDuration;

        private Builder(
                Callable<? extends Source<T>> opener,
                Function<? super T, ? extends E> mapper,
                StreamOutput<E> output
        ) {
            this.opener = Objects.requireNonNull(opener, "opener must not be null");
            this.mapper = Objects.requireNonNull(mapper, "mapper must not be null");
            this.output = Objects.requireNonNull(output, "output must not be null");
        }

        public Builder<T, E> streamId(String streamId) {
            this.streamId = Objects.requireNonNull(streamId, "streamId must not be null");
            return this;
        }

        public Builder<T, E> onCancel(Runnable onCancel) {
            this.onCancel = Objects.requireNonNull(onCancel, "onCancel must not be null");
            return this;
        }

        public Builder<T, E> listener(StreamListener listener) {
            this.listener = Objects.requireNonNull(listener, "listener must not be null");
            return this;
        }

        public Builder<T, E> autoStart(boolean autoStart) {
            this.autoStart = autoStart;
            return this;
        }

        public Builder<T, E> queueCapacity(@Nullable Integer queueCapacity) {
            this.queueCapacity = queueCapacity;
            return this;
        }

        public Builder<T, E> heartbeatInterval(@Nullable Duration heartbeatInterval) {
            this.heartbeatInterval = heartbeatInterval;
            return this;
        }

        public Builder<T, E> maxPauseDuration(@Nullable Duration maxPauseDuration) {
            this.maxPauseDuration = maxPauseDuration;
            return this;
        }

        public Builder<T, E> maxDuration(@Nullable Duration maxDuration) {
            this.maxDuration = maxDuration;
            return this;
        }

        public StreamRequest<T, E> build() {
            String resolvedId = (streamId != null) ? streamId : UUID.randomUUID().toString();
            return new StreamRequest<>(
                    resolvedId, opener, mapper, output, onCancel, listener, autoStart,
                    queueCapacity, heartbeatInterval, maxPauseDuration, maxDuration
            );
        }
    }
}
