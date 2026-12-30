package org.github.sse.core.channel;

import org.github.sse.core.api.Delivery;
import org.github.sse.core.engine.ModeParameter;
import org.jspecify.annotations.Nullable;

import java.util.Objects;

/**
 * Abstract Factory implementation for {@link Delivery#BUFFERED} mode.
 */
public final class BufferedChannelFactory implements StreamingChannelFactory {

    public static final BufferedChannelFactory INSTANCE = new BufferedChannelFactory();

    private BufferedChannelFactory() {
    }

    @Override
    public Delivery mode() {
        return Delivery.BUFFERED;
    }

    @Override
    public <E> DeliveryChannel<E> createChannel(int queueCapacity) {
        return new BufferedDeliveryChannel<>(queueCapacity);
    }

    @Override
    public ModeParameter resolveParameters(ModeParameter defaults, @Nullable Integer overrideCapacity) {
        Objects.requireNonNull(defaults, "defaults must not be null");
        int capacity = (overrideCapacity != null) ? overrideCapacity : defaults.queueCapacity();
        if (capacity < 1) throw new IllegalArgumentException("BUFFERED mode requires queueCapacity >= 1, got " + capacity);
        return (capacity == defaults.queueCapacity()) ? defaults : defaults.toBuilder().queueCapacity(capacity).build();
    }
}
