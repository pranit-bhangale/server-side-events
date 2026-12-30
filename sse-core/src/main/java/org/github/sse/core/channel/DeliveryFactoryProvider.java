package org.github.sse.core.channel;

import org.github.sse.core.api.Delivery;

import java.util.EnumMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;

/**
 * Registry/selector providing the {@link StreamingChannelFactory} matching a given {@link Delivery} mode.
 */
public final class DeliveryFactoryProvider {

    private static final DeliveryFactoryProvider DEFAULT = new DeliveryFactoryProvider(
            List.of(StrictChannelFactory.INSTANCE, BufferedChannelFactory.INSTANCE)
    );

    private final Map<Delivery, StreamingChannelFactory> factories;

    public DeliveryFactoryProvider(List<StreamingChannelFactory> factories) {
        Objects.requireNonNull(factories, "factories must not be null");
        EnumMap<Delivery, StreamingChannelFactory> map = new EnumMap<>(Delivery.class);
        for (StreamingChannelFactory factory : factories) {
            Objects.requireNonNull(factory, "factory must not be null");
            map.put(factory.mode(), factory);
        }
        this.factories = Map.copyOf(map);
    }

    /** Returns the stateless default singleton provider for {@code STRICT} and {@code BUFFERED}. */
    public static DeliveryFactoryProvider defaults() {
        return DEFAULT;
    }

    /**
     * Resolves the {@link StreamingChannelFactory} for the requested {@link Delivery} mode.
     *
     * @throws IllegalArgumentException if no factory is registered for {@code mode}
     */
    public StreamingChannelFactory forMode(Delivery mode) {
        Objects.requireNonNull(mode, "mode must not be null");
        StreamingChannelFactory factory = factories.get(mode);
        if (factory == null) {
            throw new IllegalArgumentException("No SseChannelFactory registered for mode " + mode);
        }
        return factory;
    }
}
