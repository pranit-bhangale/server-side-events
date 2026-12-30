package org.github.sse.autoconfigure.configuration;

import org.aspectj.lang.annotation.Aspect;
import org.github.sse.core.api.Streamer;
import org.github.sse.logging.aspect.StreamingAspect;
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
@EnableConfigurationProperties(LoggingProperties.class)
@ConditionalOnClass({Aspect.class, Streamer.class, StreamingAspect.class})
@ConditionalOnProperty(prefix = "sse.logging", name = "enabled", havingValue = "true", matchIfMissing = false)
public class LoggingAutoConfiguration {

    @Bean
    @ConditionalOnMissingBean
    public StreamingAspect sseStreamLoggingAspect(LoggingProperties properties) {
        return new StreamingAspect(
                properties.items(),
                properties.logErrors(),
                properties.loggerName()
        );
    }
}
