package org.github.sse.core.channel;

import org.github.sse.core.api.Delivery;
import org.github.sse.core.engine.ModeParameter;
import org.jspecify.annotations.Nullable;

import java.util.Objects;

/**
 * Abstract Factory implementation for {@link Delivery#STRICT} mode.
 * Strictly enforces {@code queueCapacity == 1}; any other value fails fast.
 */
public final class StrictChannelFactory implements StreamingChannelFactory {

    public static final StrictChannelFactory INSTANCE = new StrictChannelFactory();

    private StrictChannelFactory() {
    }

    @Override
    public Delivery mode() {
        return Delivery.STRICT;
    }

    @Override
    public <E> DeliveryChannel<E> createChannel(int queueCapacity) {
        if (queueCapacity != StrictDeliveryChannel.CAPACITY) {
            throw new IllegalArgumentException(
                    "STRICT mode requires queueCapacity == 1, got " + queueCapacity
            );
        }
        return new StrictDeliveryChannel<>();
    }

    @Override
    public ModeParameter resolveParameters(ModeParameter defaults, @Nullable Integer overrideCapacity) {
        Objects.requireNonNull(defaults, "defaults must not be null");
        if (overrideCapacity != null && overrideCapacity != StrictDeliveryChannel.CAPACITY) {
            throw new IllegalArgumentException(
                    "STRICT mode requires queueCapacity == 1, got " + overrideCapacity
            );
        }
        if (defaults.queueCapacity() != StrictDeliveryChannel.CAPACITY) {
            throw new IllegalArgumentException(
                    "STRICT mode defaults require queueCapacity == 1, got " + defaults.queueCapacity()
            );
        }
        return defaults;
    }
}
