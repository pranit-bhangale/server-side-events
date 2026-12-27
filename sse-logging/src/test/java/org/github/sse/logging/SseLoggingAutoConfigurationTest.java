package org.github.sse.logging;

import org.github.sse.core.api.Outcome;
import org.github.sse.core.api.SseStreamer;
import org.github.sse.core.api.StreamRequest;
import org.github.sse.core.api.StreamResult;
import org.github.sse.core.engine.DefaultSseStreamer;
import org.github.sse.core.engine.SseEngine;
import org.github.sse.core.engine.StreamListener;
import org.github.sse.core.engine.StreamOutput;
import org.github.sse.core.engine.StreamRegistry;
import org.github.sse.core.source.StreamSources;
import org.github.sse.logging.annotation.StreamLog;
import org.github.sse.logging.aspect.SseStreamLoggingAspect;
import org.github.sse.logging.config.SseLoggingAutoConfiguration;
import org.github.sse.logging.properties.SseLoggingProperties;
import org.github.sse.logging.config.SseLoggingAutoConfiguration;
import org.github.sse.logging.properties.SseLoggingProperties;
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

class SseLoggingAutoConfigurationTest {

    private final ApplicationContextRunner contextRunner = new ApplicationContextRunner()
            .withConfiguration(AutoConfigurations.of(SseLoggingAutoConfiguration.class))
            .withUserConfiguration(TestConfig.class);

    @Test
    void disabledByDefault() {
        contextRunner.run(context -> {
            assertThat(context).doesNotHaveBean(SseStreamLoggingAspect.class);
            assertThat(context).doesNotHaveBean(SseLoggingProperties.class);
        });
    }

    @Test
    void enabledWhenPropertyIsTrueAndInterceptsStreamSyncAndAnnotation() {
        contextRunner
                .withPropertyValues(
                        "sse.logging.enabled=true",
                        "sse.logging.items=true",
                        "sse.logging.logger-name=test.sse.stream"
                )
                .run(context -> {
                    assertThat(context).hasSingleBean(SseStreamLoggingAspect.class);
                    var props = context.getBean(SseLoggingProperties.class);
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
        SseStreamer sseStreamer() {
            return new DefaultSseStreamer(new SseEngine(4, 16, 1000), new StreamRegistry(), true);
        }

        @Bean
        SampleStreamService sampleStreamService(SseStreamer streamer) {
            return new SampleStreamService(streamer);
        }
    }

    static class SampleStreamService {

        private final SseStreamer streamer;

        SampleStreamService(SseStreamer streamer) {
            this.streamer = streamer;
        }

        @StreamLog(value = "sample-stream", items = true)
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
            return streamer.streamSync(request);
        }
    }
}
