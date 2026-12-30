package org.github.sse.core.channel;

import org.github.sse.core.api.Delivery;
import org.github.sse.core.engine.ModeParameter;

/**
 * Abstract Factory producing the cohesive {@link DeliveryChannel} and {@link ModeParameter}
 * family for a specific {@link Delivery} mode.
 */
public interface StreamingChannelFactory {

    /** The {@link Delivery} mode served by this factory. */
    Delivery mode();

    /** Creates a {@link DeliveryChannel} validated for {@link #mode()}. */
    <E> DeliveryChannel<E> createChannel(int queueCapacity);

    /** Resolves validated {@link ModeParameter} limits for {@link #mode()}. */
    ModeParameter resolveParameters(ModeParameter defaults, @org.jspecify.annotations.Nullable Integer overrideCapacity);
}
