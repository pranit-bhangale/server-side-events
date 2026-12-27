package org.github.sse.autoconfigure.config;

import org.github.sse.autoconfigure.lifecycle.SseLifecycleManager;
import org.github.sse.core.api.SseStreamer;
import org.github.sse.core.engine.DefaultSseStreamer;
import org.github.sse.core.engine.SseEngine;
import org.github.sse.core.engine.StreamRegistry;
import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;

/**
 * Spring Boot auto-configuration for the virtual-thread SSE SDK.
 *
 * <p>Registers {@link SseEngine}, {@link StreamRegistry}, {@link SseStreamer} (defaulting to
 * synchronous mode), and {@link SseLifecycleManager}. Every bean uses
 * {@link ConditionalOnMissingBean} so applications can override individual components cleanly.
 */
@AutoConfiguration
@EnableConfigurationProperties(SseProperties.class)
@ConditionalOnProperty(prefix = "sse", name = "enabled", havingValue = "true", matchIfMissing = true)
public class SseAutoConfiguration {

    @Bean
    @ConditionalOnMissingBean
    public SseEngine sseEngine(SseProperties properties) {
        return new SseEngine(
                properties.maxConnection(),
                properties.queueCapacity(),
                properties.heartbeatInterval().toMillis()
        );
    }

    @Bean
    @ConditionalOnMissingBean
    public StreamRegistry sseStreamRegistry() {
        return new StreamRegistry();
    }

    @Bean
    @ConditionalOnMissingBean
    public SseStreamer sseStreamer(
            SseEngine engine,
            StreamRegistry registry,
            SseProperties properties
    ) {
        return new DefaultSseStreamer(engine, registry, properties.asyncEnabled());
    }

    @Bean
    @ConditionalOnMissingBean
    public SseLifecycleManager sseLifecycleManager(SseEngine engine) {
        return new SseLifecycleManager(engine);
    }
}
