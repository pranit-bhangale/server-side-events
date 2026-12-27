package org.github.sse.logging.config;

import org.aspectj.lang.annotation.Aspect;
import org.github.sse.core.api.SseStreamer;
import org.github.sse.logging.aspect.SseStreamLoggingAspect;
import org.github.sse.logging.properties.SseLoggingProperties;
import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.condition.ConditionalOnClass;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.EnableAspectJAutoProxy;

/**
 * Auto-configuration for opt-in AspectJ/Spring AOP logging of SSE streams.
 *
 * <p>Disabled by default. Enable explicitly by setting {@code sse.logging.enabled=true}.
 */
@AutoConfiguration
@EnableAspectJAutoProxy
@EnableConfigurationProperties(SseLoggingProperties.class)
@ConditionalOnClass({Aspect.class, SseStreamer.class})
@ConditionalOnProperty(prefix = "sse.logging", name = "enabled", havingValue = "true", matchIfMissing = false)
public class SseLoggingAutoConfiguration {

    @Bean
    @ConditionalOnMissingBean
    public SseStreamLoggingAspect sseStreamLoggingAspect(SseLoggingProperties properties) {
        return new SseStreamLoggingAspect(properties);
    }
}
