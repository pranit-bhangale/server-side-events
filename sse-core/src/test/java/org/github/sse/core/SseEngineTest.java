package org.github.sse.core;

import org.github.sse.core.api.Delivery;
import org.github.sse.core.api.Outcome;
import org.github.sse.core.api.SseFuture;
import org.github.sse.core.api.SseState;
import org.github.sse.core.api.StreamRequest;
import org.github.sse.core.api.StreamResult;
import org.github.sse.core.engine.DefaultSseStreamer;
import org.github.sse.core.engine.SseEngine;
import org.github.sse.core.engine.StreamOutput;
import org.github.sse.core.engine.StreamRegistry;
import org.github.sse.core.source.StreamSources;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class SseEngineTest {

    @Test
    void streamSyncRunsOnVirtualThreadsAndCompletesInOrder() {
        var engine = new SseEngine(4, 16, 1000);
        var registry = new StreamRegistry();
        var streamer = new DefaultSseStreamer(engine, registry);
        var collected = new CopyOnWriteArrayList<String>();
        var producerVirtual = new AtomicBoolean(false);
        var writerVirtual = new AtomicBoolean(false);
        var doneCalled = new AtomicBoolean(false);

        StreamRequest<Integer, String> request = StreamRequest.builder(
                () -> {
                    producerVirtual.set(Thread.currentThread().isVirtual());
                    return StreamSources.of(Stream.of(1, 2, 3, 4, 5));
                },
                i -> "event-" + i,
                new RecordingOutput(collected, writerVirtual, doneCalled, new AtomicBoolean())
        ).build();

        StreamResult result = streamer.streamSync(request);

        assertThat(result.outcome()).isEqualTo(Outcome.COMPLETED);
        assertThat(result.produced()).isEqualTo(5);
        assertThat(result.consumed()).isEqualTo(5);
        assertThat(result.error()).isNull();
        assertThat(collected).containsExactly("event-1", "event-2", "event-3", "event-4", "event-5");
        assertThat(doneCalled).isTrue();
        assertThat(producerVirtual).isTrue();
        assertThat(writerVirtual).isTrue();
        assertThat(engine.activeStreams()).isZero();
        assertThat(registry.activeCount()).isZero();
    }

    @Test
    void streamAsyncDisabledByDefault() {
        var engine = new SseEngine(4, 16, 1000);
        var registry = new StreamRegistry();
        var streamer = new DefaultSseStreamer(engine, registry);
        var collected = new CopyOnWriteArrayList<String>();

        StreamRequest<String, String> request = StreamRequest.of(
                () -> StreamSources.of(Stream.of("a")),
                s -> s,
                new RecordingOutput(collected, new AtomicBoolean(), new AtomicBoolean(), new AtomicBoolean())
        );

        assertThatThrownBy(() -> streamer.streamAsync(request))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("sse.async-enabled=true");
    }

    @Test
    void streamAsyncSupportsPauseBeforeStartResumeAndOrderPreservation() throws Exception {
        var engine = new SseEngine(4, 4, 100);
        var registry = new StreamRegistry();
        var streamer = new DefaultSseStreamer(engine, registry, true);
        var collected = new CopyOnWriteArrayList<String>();
        var firstDelivered = new CountDownLatch(1);
        var doneCalled = new AtomicBoolean(false);

        StreamOutput<String> out = new StreamOutput<>() {
            @Override
            public void data(String event) {
                collected.add(event);
                firstDelivered.countDown();
            }

            @Override
            public void heartbeat() {
            }

            @Override
            public void done() {
                doneCalled.set(true);
            }

            @Override
            public void failed() {
            }

            @Override
            public void close() {
            }
        };

        StreamRequest<String, String> request = StreamRequest.builder(
                        () -> StreamSources.of(Stream.of("1", "2", "3", "4")),
                        s -> s,
                        out
                )
                .delivery(Delivery.STRICT)
                .autoStart(false)
                .build();

        SseFuture future = streamer.streamAsync(request);
        assertThat(future.sseState()).isEqualTo(SseState.READY);

        assertThat(future.pause()).isTrue();
        assertThat(future.sseState()).isEqualTo(SseState.PAUSED);
        assertThat(future.start()).isTrue();
        assertThat(future.sseState()).isEqualTo(SseState.PAUSED);
        assertThat(collected).isEmpty();

        assertThat(future.resume()).isTrue();
        assertThat(firstDelivered.await(5, TimeUnit.SECONDS)).isTrue();

        StreamResult result = future.get(5, TimeUnit.SECONDS);
        assertThat(result.outcome()).isEqualTo(Outcome.COMPLETED);
        assertThat(collected).containsExactly("1", "2", "3", "4");
        assertThat(doneCalled).isTrue();
        assertThat(future.sseState()).isEqualTo(SseState.CLOSED);
        assertThat(engine.activeStreams()).isZero();
    }

    @Test
    void streamAsyncEndCancelsAndInvokesOnCancel() throws Exception {
        var engine = new SseEngine(2, 2, 100);
        var registry = new StreamRegistry();
        var streamer = new DefaultSseStreamer(engine, registry, true);
        var started = new CountDownLatch(1);
        var cancelled = new AtomicBoolean(false);
        var emitted = new AtomicInteger();

        StreamRequest<Integer, String> request = StreamRequest.builder(
                        () -> StreamSources.of(Stream.generate(() -> {
                            started.countDown();
                            return emitted.incrementAndGet();
                        })),
                        i -> "tick-" + i,
                        new RecordingOutput(new CopyOnWriteArrayList<>(), new AtomicBoolean(), new AtomicBoolean(), new AtomicBoolean())
                )
                .onCancel(() -> cancelled.set(true))
                .build();

        SseFuture future = streamer.streamAsync(request);
        assertThat(started.await(5, TimeUnit.SECONDS)).isTrue();
        assertThat(future.end()).isTrue();

        StreamResult result = future.get(5, TimeUnit.SECONDS);
        assertThat(result.outcome()).isEqualTo(Outcome.CANCELLED);
        assertThat(cancelled).isTrue();
        assertThat(engine.activeStreams()).isZero();
        assertThat(registry.activeCount()).isZero();
    }

    @Test
    void enforcesMaxStreamsCapacity() throws Exception {
        var engine = new SseEngine(1, 2, 100);
        var registry = new StreamRegistry();
        var streamer = new DefaultSseStreamer(engine, registry, true);
        var releaseFirst = new CountDownLatch(1);
        var openedFirst = new CountDownLatch(1);

        StreamRequest<String, String> blocking = StreamRequest.builder(
                        () -> {
                            openedFirst.countDown();
                            releaseFirst.await();
                            return StreamSources.of(Stream.of("only"));
                        },
                        s -> s,
                        new RecordingOutput(new CopyOnWriteArrayList<>(), new AtomicBoolean(), new AtomicBoolean(), new AtomicBoolean())
                )
                .build();

        SseFuture first = streamer.streamAsync(blocking);
        assertThat(openedFirst.await(5, TimeUnit.SECONDS)).isTrue();

        StreamRequest<String, String> second = StreamRequest.of(
                () -> StreamSources.of(Stream.of("rejected")),
                s -> s,
                new RecordingOutput(new CopyOnWriteArrayList<>(), new AtomicBoolean(), new AtomicBoolean(), new AtomicBoolean())
        );
        assertThatThrownBy(() -> streamer.streamSync(second))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("at capacity");

        releaseFirst.countDown();
        assertThat(first.get(5, TimeUnit.SECONDS).outcome()).isEqualTo(Outcome.COMPLETED);
        assertThat(engine.activeStreams()).isZero();
    }

    @Test
    void sourceFailureCompletesWithFailedOutcome() {
        var engine = new SseEngine(2, 4, 100);
        var registry = new StreamRegistry();
        var streamer = new DefaultSseStreamer(engine, registry);
        var failedCalled = new AtomicBoolean(false);

        StreamRequest<String, String> request = StreamRequest.of(
                () -> {
                    throw new IllegalArgumentException("boom");
                },
                s -> s,
                new RecordingOutput(new CopyOnWriteArrayList<>(), new AtomicBoolean(), new AtomicBoolean(), failedCalled)
        );

        StreamResult result = streamer.streamSync(request);
        assertThat(result.outcome()).isEqualTo(Outcome.FAILED);
        assertThat(result.error()).isInstanceOf(IllegalArgumentException.class).hasMessage("boom");
        assertThat(failedCalled).isTrue();
    }

    private record RecordingOutput(
            List<String> events,
            AtomicBoolean writerVirtual,
            AtomicBoolean doneCalled,
            AtomicBoolean failedCalled
    ) implements StreamOutput<String> {

        @Override
        public void data(String event) {
            writerVirtual.set(Thread.currentThread().isVirtual());
            events.add(event);
        }

        @Override
        public void heartbeat() {
            writerVirtual.set(Thread.currentThread().isVirtual());
        }

        @Override
        public void done() {
            doneCalled.set(true);
        }

        @Override
        public void failed() {
            failedCalled.set(true);
        }

        @Override
        public void close() {
        }
    }
}
