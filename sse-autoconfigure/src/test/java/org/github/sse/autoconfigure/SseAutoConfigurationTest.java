package org.github.sse.autoconfigure;

import org.github.sse.autoconfigure.config.SseAutoConfiguration;
import org.github.sse.autoconfigure.config.SseProperties;
import org.github.sse.autoconfigure.lifecycle.SseLifecycleManager;
import org.github.sse.core.api.Delivery;
import org.github.sse.core.api.SseStreamer;
import org.github.sse.core.engine.DefaultSseStreamer;
import org.github.sse.core.engine.SseEngine;
import org.github.sse.core.engine.StreamRegistry;
import org.junit.jupiter.api.Test;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;

import static org.assertj.core.api.Assertions.assertThat;

class SseAutoConfigurationTest {

    private final ApplicationContextRunner contextRunner = new ApplicationContextRunner()
            .withConfiguration(AutoConfigurations.of(SseAutoConfiguration.class));

    @Test
    void registersDefaultBeansWithSyncDefault() {
        contextRunner.run(context -> {
            assertThat(context).hasSingleBean(SseEngine.class);
            assertThat(context).hasSingleBean(StreamRegistry.class);
            assertThat(context).hasSingleBean(SseStreamer.class);
            assertThat(context).hasSingleBean(SseLifecycleManager.class);

            var props = context.getBean(SseProperties.class);
            assertThat(props.enabled()).isTrue();
            assertThat(props.asyncEnabled()).isFalse();
            assertThat(props.defaultMode()).isEqualTo(Delivery.BUFFERED);

            var streamer = (DefaultSseStreamer) context.getBean(SseStreamer.class);
            assertThat(streamer.isAsyncEnabled()).isFalse();
        });
    }

    @Test
    void enablesAsyncWhenConfigured() {
        contextRunner
                .withPropertyValues(
                        "sse.async-enabled=true",
                        "sse.max-connection=50",
                        "sse.queue-capacity=128",
                        "sse.heartbeat-interval=5s",
                        "sse.max-duration=10m",
                        "sse.default-mode=strict"
                )
                .run(context -> {
                    var props = context.getBean(SseProperties.class);
                    assertThat(props.asyncEnabled()).isTrue();
                    assertThat(props.maxConnection()).isEqualTo(50);
                    assertThat(props.queueCapacity()).isEqualTo(128);
                    assertThat(props.defaultMode()).isEqualTo(Delivery.STRICT);

                    var streamer = (DefaultSseStreamer) context.getBean(SseStreamer.class);
                    assertThat(streamer.isAsyncEnabled()).isTrue();
                });
    }

    @Test
    void backsOffWhenDisabled() {
        contextRunner
                .withPropertyValues("sse.enabled=false")
                .run(context -> {
                    assertThat(context).doesNotHaveBean(SseEngine.class);
                    assertThat(context).doesNotHaveBean(SseStreamer.class);
                });
    }
}
