package org.github.sse.autoconfigure;

import org.github.sse.autoconfigure.configuration.StreamingAutoConfiguration;
import org.github.sse.autoconfigure.configuration.StreamingProperties;
import org.github.sse.autoconfigure.lifecycle.StreamingLifecycleManager;
import org.github.sse.core.api.Delivery;
import org.github.sse.core.api.Streamer;
import org.github.sse.core.channel.DeliveryFactoryProvider;
import org.github.sse.core.engine.DefaultStreamer;
import org.github.sse.core.engine.StreamingEngine;
import org.github.sse.core.engine.StreamRegistry;
import org.junit.jupiter.api.Test;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;

import java.time.Duration;

import static org.assertj.core.api.Assertions.assertThat;

class StreamingAutoConfigurationTest {

    private final ApplicationContextRunner contextRunner = new ApplicationContextRunner()
            .withConfiguration(AutoConfigurations.of(StreamingAutoConfiguration.class));

    @Test
    void registersSingletonBeansWithSeparateStrictAndBufferedDefaults() {
        contextRunner.run(context -> {
            assertThat(context).hasSingleBean(DeliveryFactoryProvider.class);
            assertThat(context).hasSingleBean(StreamingEngine.class);
            assertThat(context).hasSingleBean(StreamRegistry.class);
            assertThat(context).hasSingleBean(Streamer.class);
            assertThat(context).hasSingleBean(StreamingLifecycleManager.class);

            var props = context.getBean(StreamingProperties.class);
            assertThat(props.enabled()).isTrue();
            assertThat(props.asyncEnabled()).isFalse();
            assertThat(props.maxConnection()).isEqualTo(1000);
            assertThat(props.shutdownTimeout()).isEqualTo(Duration.ofSeconds(10));

            assertThat(props.strict().queueCapacity()).isEqualTo(1);
            assertThat(props.strict().heartbeatInterval()).isEqualTo(Duration.ofSeconds(15));
            assertThat(props.strict().maxDuration()).isEqualTo(Duration.ofMinutes(30));
            assertThat(props.strict().maxPauseDuration()).isEqualTo(Duration.ofMinutes(5));

            assertThat(props.buffered().queueCapacity()).isEqualTo(256);
            assertThat(props.buffered().heartbeatInterval()).isEqualTo(Duration.ofSeconds(15));
            assertThat(props.buffered().maxDuration()).isEqualTo(Duration.ofMinutes(30));
            assertThat(props.buffered().maxPauseDuration()).isEqualTo(Duration.ofMinutes(5));

            assertThat(props.events().doneName()).isEqualTo("done");
            assertThat(props.events().stateName()).isEqualTo("stream-state");
            assertThat(props.events().emitStateEvents()).isFalse();

            var streamer = (DefaultStreamer) context.getBean(Streamer.class);
            assertThat(streamer.isAsyncEnabled()).isFalse();
        });
    }

    @Test
    void bindsSeparateStrictBufferedAndEventProperties() {
        contextRunner
                .withPropertyValues(
                        "sse.async-enabled=true",
                        "sse.max-connection=50",
                        "sse.shutdown-timeout=20s",
                        "sse.strict.heartbeat-interval=5s",
                        "sse.strict.max-duration=10m",
                        "sse.strict.max-pause-duration=2m",
                        "sse.buffered.queue-capacity=128",
                        "sse.buffered.heartbeat-interval=8s",
                        "sse.buffered.max-duration=15m",
                        "sse.buffered.max-pause-duration=3m",
                        "sse.events.done-name=complete",
                        "sse.events.state-name=status",
                        "sse.events.emit-state-events=true"
                )
                .run(context -> {
                    var props = context.getBean(StreamingProperties.class);
                    assertThat(props.asyncEnabled()).isTrue();
                    assertThat(props.maxConnection()).isEqualTo(50);
                    assertThat(props.shutdownTimeout()).isEqualTo(Duration.ofSeconds(20));

                    assertThat(props.forMode(Delivery.STRICT).queueCapacity()).isEqualTo(1);
                    assertThat(props.forMode(Delivery.STRICT).heartbeatInterval()).isEqualTo(Duration.ofSeconds(5));
                    assertThat(props.forMode(Delivery.STRICT).maxDuration()).isEqualTo(Duration.ofMinutes(10));
                    assertThat(props.forMode(Delivery.STRICT).maxPauseDuration()).isEqualTo(Duration.ofMinutes(2));

                    assertThat(props.forMode(Delivery.BUFFERED).queueCapacity()).isEqualTo(128);
                    assertThat(props.forMode(Delivery.BUFFERED).heartbeatInterval()).isEqualTo(Duration.ofSeconds(8));
                    assertThat(props.forMode(Delivery.BUFFERED).maxDuration()).isEqualTo(Duration.ofMinutes(15));
                    assertThat(props.forMode(Delivery.BUFFERED).maxPauseDuration()).isEqualTo(Duration.ofMinutes(3));

                    assertThat(props.events().doneName()).isEqualTo("complete");
                    assertThat(props.events().stateName()).isEqualTo("status");
                    assertThat(props.events().emitStateEvents()).isTrue();

                    var streamer = (DefaultStreamer) context.getBean(Streamer.class);
                    assertThat(streamer.isAsyncEnabled()).isTrue();
                });
    }

    @Test
    void failsFastWhenStrictQueueCapacityIsNotOne() {
        contextRunner
                .withPropertyValues("sse.strict.queue-capacity=4")
                .run(context -> assertThat(context).hasFailed());
    }

    @Test
    void backsOffWhenDisabled() {
        contextRunner
                .withPropertyValues("sse.enabled=false")
                .run(context -> {
                    assertThat(context).doesNotHaveBean(StreamingEngine.class);
                    assertThat(context).doesNotHaveBean(Streamer.class);
                });
    }
}
