package org.github.sse.core.engine;

import io.spring.streamsource.Source;
import org.github.sse.core.api.Delivery;
import org.github.sse.core.channel.DeliveryChannel;
import org.github.sse.core.channel.DeliveryFactoryProvider;
import org.github.sse.core.channel.StreamingChannelFactory;
import org.jspecify.annotations.Nullable;

import java.time.Duration;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.Callable;
import java.util.function.Function;

/**
 * Framework-free virtual-thread SSE engine coordinating admission control,
 * mode-specific {@link DeliveryFactoryProvider}, and {@link StreamingSession} creation.
 */
public final class StreamingEngine {

    private final StreamAdmissionControl admission;
    private final DeliveryFactoryProvider factoryProvider;
    private final Function<Delivery, ModeParameter> modeDefaults;

    public StreamingEngine(int maxStreams, int bufferedQueueCapacity, long heartbeatMillis) {
        this(maxStreams, mode -> ModeParameter.builder()
                .queueCapacity(mode == Delivery.STRICT ? 1 : bufferedQueueCapacity)
                .heartbeatInterval(Duration.ofMillis(heartbeatMillis))
                .build(), DeliveryFactoryProvider.defaults()
        );
    }

    public StreamingEngine(
            int maxStreams, Function<Delivery, ModeParameter> modeDefaults, DeliveryFactoryProvider factoryProvider
    ) {
        this.admission = new StreamAdmissionControl(maxStreams);
        this.modeDefaults = Objects.requireNonNull(modeDefaults, "modeDefaults must not be null");
        this.factoryProvider = Objects.requireNonNull(factoryProvider, "factoryProvider must not be null");
    }

    /**
     * Resolves the {@link StreamingChannelFactory} bound to {@code mode}.
     */
    public StreamingChannelFactory channelFactory(Delivery mode) {
        return factoryProvider.forMode(mode);
    }

    /**
     * Convenience overload using {@link #defaultParameters(Delivery)} and optional capacity override.
     */
    public <T, E> Optional<StreamingSession<T, E>> createSession(
            String streamId, Callable<? extends Source<T>> opener,
            Function<? super T, ? extends E> mapper, Runnable onCancel,
            StreamOutput<E> out, StreamListener listener, Delivery mode,
            @Nullable Integer overrideQueueCapacity
    ) {
        StreamingChannelFactory factory = factoryProvider.forMode(mode);
        ModeParameter resolved = factory.resolveParameters(defaultParameters(mode), overrideQueueCapacity);
        return createSession(streamId, opener, mapper, onCancel, out, listener, mode, resolved);
    }

    /**
     * Resolves the default {@link ModeParameter} bound to {@code mode}.
     */
    public ModeParameter defaultParameters(Delivery mode) {
        Objects.requireNonNull(mode, "mode must not be null");
        return Objects.requireNonNull(modeDefaults.apply(mode), "modeDefaults returned null for " + mode);
    }

    /**
     * Creates a new {@link StreamingSession} using the specified mode's Abstract Factory and parameters.
     * Zero channels or threads are allocated if admission is rejected.
     */
    public <T, E> Optional<StreamingSession<T, E>> createSession(
            String streamId, Callable<? extends Source<T>> opener,
            Function<? super T, ? extends E> mapper, Runnable onCancel,
            StreamOutput<E> out, StreamListener listener,
            Delivery mode, ModeParameter modeParameter
    ) {
        Objects.requireNonNull(streamId, "streamId must not be null");
        Objects.requireNonNull(opener, "opener must not be null");
        Objects.requireNonNull(mapper, "mapper must not be null");
        Objects.requireNonNull(onCancel, "onCancel must not be null");
        Objects.requireNonNull(out, "out must not be null");
        Objects.requireNonNull(listener, "listener must not be null");
        Objects.requireNonNull(mode, "mode must not be null");
        Objects.requireNonNull(modeParameter, "modeParameter must not be null");

        StreamingChannelFactory factory = factoryProvider.forMode(mode);
        ModeParameter validated = factory.resolveParameters(modeParameter, modeParameter.queueCapacity());

        if (!admission.tryAcquire()) return Optional.empty();

        DeliveryChannel<E> channel = factory.createChannel(validated.queueCapacity());
        StreamingSession<T, E> session = new StreamingSession<>(
                streamId, mode, channel,
                validated.heartbeatInterval(),
                validated.maxPauseDuration(),
                validated.maxDuration(),
                opener, mapper, onCancel,
                out, listener, admission::release
        );

        if (!admission.register(session)) return Optional.empty();
        
        return Optional.of(session);
    }

    public int activeStreams() {
        return admission.activeCount();
    }

    public void open() {
        admission.open();
    }

    public void shutdown() {
        admission.shutdown();
    }

    public boolean awaitTermination(Duration timeout) throws InterruptedException {
        return admission.awaitTermination(timeout);
    }
}
