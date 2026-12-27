package org.github.sse.core.api;

import io.spring.streamsource.Source;
import org.github.sse.core.engine.StreamListener;
import org.github.sse.core.engine.StreamOutput;
import org.jspecify.annotations.Nullable;

import java.util.Objects;
import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.function.Function;

/**
 * Immutable specification for starting an SSE stream via {@link SseStreamer}.
 *
 * @param streamId  unique stream identifier (generated when omitted)
 * @param opener    opens the {@link Source}; invoked and closed on the producer virtual thread
 * @param mapper    converts each non-null source item into a transport event; must not return {@code null}
 * @param output    destination sink written exclusively by the writer virtual thread
 * @param onCancel  idempotent callback invoked when the stream stops before completion
 * @param listener  lifecycle observer
 * @param delivery  backpressure mode ({@link Delivery#BUFFERED} or {@link Delivery#STRICT})
 * @param autoStart whether {@link SseStreamer#streamAsync(StreamRequest)} starts immediately
 * @param <T>       source item type
 * @param <E>       encoded event type
 */
public record StreamRequest<T, E>(
        String streamId,
        Callable<? extends Source<T>> opener,
        Function<? super T, ? extends E> mapper,
        StreamOutput<E> output,
        Runnable onCancel,
        StreamListener listener,
        Delivery delivery,
        boolean autoStart
) {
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
        Objects.requireNonNull(delivery, "delivery must not be null");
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

    public static final class Builder<T, E> {
        private final Callable<? extends Source<T>> opener;
        private final Function<? super T, ? extends E> mapper;
        private final StreamOutput<E> output;
        private @Nullable String streamId;
        private Runnable onCancel = () -> {
        };
        private StreamListener listener = StreamListener.NONE;
        private Delivery delivery = Delivery.BUFFERED;
        private boolean autoStart = true;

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

        public Builder<T, E> delivery(Delivery delivery) {
            this.delivery = Objects.requireNonNull(delivery, "delivery must not be null");
            return this;
        }

        public Builder<T, E> autoStart(boolean autoStart) {
            this.autoStart = autoStart;
            return this;
        }

        public StreamRequest<T, E> build() {
            String resolvedId = (streamId != null) ? streamId : UUID.randomUUID().toString();
            return new StreamRequest<>(resolvedId, opener, mapper, output, onCancel, listener, delivery, autoStart);
        }
    }
}
