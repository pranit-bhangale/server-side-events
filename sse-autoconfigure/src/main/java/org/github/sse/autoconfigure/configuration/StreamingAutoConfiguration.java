package org.github.sse.autoconfigure.configuration;

import org.github.sse.autoconfigure.lifecycle.StreamingLifecycleManager;
import org.github.sse.core.api.Streamer;
import org.github.sse.core.channel.BufferedChannelFactory;
import org.github.sse.core.channel.DeliveryFactoryProvider;
import org.github.sse.core.channel.StreamingChannelFactory;
import org.github.sse.core.channel.StrictChannelFactory;
import org.github.sse.core.engine.DefaultStreamer;
import org.github.sse.core.engine.StreamingEngine;
import org.github.sse.core.engine.StreamRegistry;
import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;

import java.util.List;

/**
 * Spring Boot auto-configuration for the virtual-thread SSE SDK.
 *
 * <p>Wires singleton {@link DeliveryFactoryProvider}, {@link StreamingEngine}, {@link StreamRegistry},
 * {@link Streamer}, and {@link StreamingLifecycleManager} beans. Every bean uses
 * {@link ConditionalOnMissingBean} so applications can override individual components cleanly.
 */
@AutoConfiguration
@EnableConfigurationProperties(StreamingProperties.class)
@ConditionalOnProperty(prefix = "sse", name = "enabled", havingValue = "true", matchIfMissing = true)
public class StreamingAutoConfiguration {

    @Bean
    @ConditionalOnMissingBean
    public DeliveryFactoryProvider sseDeliveryFactoryProvider(List<StreamingChannelFactory> customFactories) {
        if (customFactories.isEmpty()) {
            return new DeliveryFactoryProvider(List.of(StrictChannelFactory.INSTANCE, BufferedChannelFactory.INSTANCE));
        }
        return new DeliveryFactoryProvider(customFactories);
    }

    @Bean
    @ConditionalOnMissingBean
    public StreamingEngine sseEngine(StreamingProperties properties, DeliveryFactoryProvider factoryProvider) {
        return new StreamingEngine(properties.maxConnection(), properties::toModeParameter, factoryProvider);
    }

    @Bean
    @ConditionalOnMissingBean
    public StreamRegistry sseStreamRegistry() {
        return new StreamRegistry();
    }

    @Bean
    @ConditionalOnMissingBean
    public Streamer sseStreamer(
            StreamingEngine engine,
            StreamRegistry registry,
            StreamingProperties properties
    ) {
        return new DefaultStreamer(engine, registry, properties.asyncEnabled());
    }

    @Bean
    @ConditionalOnMissingBean
    public StreamingLifecycleManager sseLifecycleManager(StreamingEngine engine, StreamingProperties properties) {
        return new StreamingLifecycleManager(engine, properties.shutdownTimeout());
    }
}
