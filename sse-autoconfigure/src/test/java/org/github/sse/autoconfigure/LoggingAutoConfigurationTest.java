package org.github.sse.autoconfigure;

import org.github.sse.autoconfigure.configuration.LoggingAutoConfiguration;
import org.github.sse.autoconfigure.configuration.LoggingProperties;
import org.github.sse.core.api.Delivery;
import org.github.sse.core.api.Outcome;
import org.github.sse.core.api.StreamRequest;
import org.github.sse.core.api.StreamResult;
import org.github.sse.core.api.Streamer;
import org.github.sse.core.engine.DefaultStreamer;
import org.github.sse.core.engine.StreamListener;
import org.github.sse.core.engine.StreamOutput;
import org.github.sse.core.engine.StreamRegistry;
import org.github.sse.core.engine.StreamingEngine;
import org.github.sse.core.source.StreamSources;
import org.github.sse.logging.annotation.Streaming;
import org.github.sse.logging.aspect.StreamingAspect;
import org.junit.jupiter.api.Test;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;

class LoggingAutoConfigurationTest {

    private final ApplicationContextRunner contextRunner = new ApplicationContextRunner()
            .withConfiguration(AutoConfigurations.of(LoggingAutoConfiguration.class))
            .withUserConfiguration(TestConfig.class);

    @Test
    void disabledByDefault() {
        contextRunner.run(context -> {
            assertThat(context).doesNotHaveBean(StreamingAspect.class);
            assertThat(context).doesNotHaveBean(LoggingProperties.class);
        });
    }

    @Test
    void enabledWhenPropertyIsTrueAndInterceptsFluentStreamSyncAndAnnotation() {
        contextRunner
                .withPropertyValues(
                        "sse.logging.enabled=true",
                        "sse.logging.items=true",
                        "sse.logging.logger-name=test.sse.stream"
                )
                .run(context -> {
                    assertThat(context).hasSingleBean(StreamingAspect.class);
                    var props = context.getBean(LoggingProperties.class);
                    assertThat(props.enabled()).isTrue();
                    assertThat(props.items()).isTrue();
                    assertThat(props.loggerName()).isEqualTo("test.sse.stream");

                    var service = context.getBean(SampleStreamService.class);
                    var events = new CopyOnWriteArrayList<String>();
                    var produced = new AtomicInteger();
                    var consumed = new AtomicInteger();
                    var closed = new AtomicInteger();

                    StreamResult result = service.runStream(events, new StreamListener() {
                        @Override
                        public void produced(long seq) {
                            produced.incrementAndGet();
                        }

                        @Override
                        public void consumed(long seq) {
                            consumed.incrementAndGet();
                        }

                        @Override
                        public void closed(Outcome outcome, long p, long c) {
                            closed.incrementAndGet();
                        }
                    });

                    assertThat(result.outcome()).isEqualTo(Outcome.COMPLETED);
                    assertThat(events).containsExactly("a", "b", "c");
                    assertThat(produced).hasValue(3);
                    assertThat(consumed).hasValue(3);
                    assertThat(closed).hasValue(1);
                });
    }

    @Configuration
    static class TestConfig {

        @Bean
        Streamer sseStreamer() {
            return new DefaultStreamer(new StreamingEngine(4, 16, 1000), new StreamRegistry(), true);
        }

        @Bean
        SampleStreamService sampleStreamService(Streamer streamer) {
            return new SampleStreamService(streamer);
        }
    }

    static class SampleStreamService {

        private final Streamer streamer;

        SampleStreamService(Streamer streamer) {
            this.streamer = streamer;
        }

        @Streaming(value = "sample-stream", items = true)
        StreamResult runStream(List<String> sink, StreamListener listener) {
            StreamRequest<String, String> request = StreamRequest.builder(
                            () -> StreamSources.of(Stream.of("a", "b", "c")),
                            s -> s,
                            new StreamOutput<>() {
                                @Override
                                public void data(String event) {
                                    sink.add(event);
                                }

                                @Override
                                public void heartbeat() {
                                }

                                @Override
                                public void done() {
                                }

                                @Override
                                public void failed() {
                                }

                                @Override
                                public void close() {
                                }
                            }
                    )
                    .listener(listener)
                    .build();
            return streamer.streamSync(Delivery.STRICT).stream(request);
        }
    }
}
