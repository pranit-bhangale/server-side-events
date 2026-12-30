package org.github.sse.core;

import io.spring.streamsource.AbstractSource;
import io.spring.streamsource.Source;
import org.github.sse.core.api.Delivery;
import org.github.sse.core.api.Outcome;
import org.github.sse.core.api.StreamingFuture;
import org.github.sse.core.api.StreamingState;
import org.github.sse.core.api.StreamRequest;
import org.github.sse.core.api.StreamResult;
import org.github.sse.core.channel.BufferedChannelFactory;
import org.github.sse.core.channel.BufferedDeliveryChannel;
import org.github.sse.core.channel.DeliveryFactoryProvider;
import org.github.sse.core.channel.StreamItem;
import org.github.sse.core.channel.StrictChannelFactory;
import org.github.sse.core.engine.DefaultStreamer;
import org.github.sse.core.engine.ModeParameter;
import org.github.sse.core.engine.StreamingEngine;
import org.github.sse.core.engine.StreamListener;
import org.github.sse.core.engine.StreamOutput;
import org.github.sse.core.engine.StreamRegistry;
import org.github.sse.core.engine.CompositeStreamListener;
import org.github.sse.core.source.StreamSources;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class StreamingEngineTest {

    @Test
    void streamSyncFluentRunsOnVirtualThreadsAndCompletesInOrder() {
        var engine = new StreamingEngine(4, 16, 1000);
        var registry = new StreamRegistry();
        var streamer = new DefaultStreamer(engine, registry);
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

        StreamResult result = streamer.streamSync(Delivery.BUFFERED).stream(request);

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
    void strictModeEnforcesCapacityOneAndZeroPrefetch() throws Exception {
        var engine = new StreamingEngine(2, 16, 1000);
        var registry = new StreamRegistry();
        var streamer = new DefaultStreamer(engine, registry, true);

        // Factory strictly rejects any capacity != 1.
        assertThatThrownBy(() -> StrictChannelFactory.INSTANCE.createChannel(2))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("queueCapacity == 1");
        assertThatThrownBy(() -> StrictChannelFactory.INSTANCE.resolveParameters(
                ModeParameter.builder().queueCapacity(1).build(), 4))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("queueCapacity == 1");

        // Request override != 1 fails fast for STRICT.
        StreamRequest<String, String> invalid = StreamRequest.builder(
                        () -> StreamSources.of(Stream.of("a")),
                        s -> s,
                        new RecordingOutput(new CopyOnWriteArrayList<>(), new AtomicBoolean(), new AtomicBoolean(), new AtomicBoolean())
                )
                .queueCapacity(2)
                .build();
        assertThatThrownBy(() -> streamer.streamSync(Delivery.STRICT).stream(invalid))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("queueCapacity == 1");

        // Verify strict lockstep: item 2 must NOT be read before item 1 is written.
        var sequence = new CopyOnWriteArrayList<String>();
        var firstRead = new CountDownLatch(1);
        var allowFirstWrite = new CountDownLatch(1);

        Source<Integer> source = new AbstractSource<>() {
            private int idx;

            @Override
            protected @Nullable Integer receiveItem() {
                if (idx >= 3) {
                    return null;
                }
                int val = ++idx;
                sequence.add("read-" + val);
                if (val == 1) {
                    firstRead.countDown();
                }
                return val;
            }

            @Override
            protected void handleClose(@Nullable Throwable failure) {
            }
        };

        StreamOutput<String> out = new StreamOutput<>() {
            @Override
            public void data(String event) {
                if ("1".equals(event)) {
                    try {
                        allowFirstWrite.await(5, TimeUnit.SECONDS);
                    } catch (InterruptedException ex) {
                        Thread.currentThread().interrupt();
                    }
                }
                sequence.add("write-" + event);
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
        };

        StreamingFuture future = streamer.streamAsync(Delivery.STRICT)
                .stream(StreamRequest.of(() -> source, String::valueOf, out));

        assertThat(firstRead.await(5, TimeUnit.SECONDS)).isTrue();
        Thread.sleep(60);
        // Item 2 must not have been read yet while item 1 is still being written.
        assertThat(sequence).containsExactly("read-1");

        allowFirstWrite.countDown();
        StreamResult result = future.get(5, TimeUnit.SECONDS);
        assertThat(result.outcome()).isEqualTo(Outcome.COMPLETED);
        assertThat(sequence).containsExactly("read-1", "write-1", "read-2", "write-2", "read-3", "write-3");
    }

    @Test
    void bufferedChannelAllowsTerminalSignalWhenBufferIsFull() throws Exception {
        var channel = new BufferedDeliveryChannel<String>(1);
        assertThat(channel.awaitCredit()).isTrue();
        assertThat(channel.publish(new StreamItem.Data<>("one"))).isTrue();
        // Buffer is full (size == 1), yet Done signal MUST NOT block.
        assertThat(channel.publish(new StreamItem.Done<>())).isTrue();

        assertThat(channel.poll(Duration.ofSeconds(1))).isEqualTo(new StreamItem.Data<>("one"));
        channel.ack();
        assertThat(channel.poll(Duration.ofSeconds(1))).isEqualTo(new StreamItem.Done<>());
    }

    @Test
    void streamAsyncDisabledByDefault() {
        var engine = new StreamingEngine(4, 16, 1000);
        var registry = new StreamRegistry();
        var streamer = new DefaultStreamer(engine, registry);
        var collected = new CopyOnWriteArrayList<String>();

        StreamRequest<String, String> request = StreamRequest.of(
                () -> StreamSources.of(Stream.of("a")),
                s -> s,
                new RecordingOutput(collected, new AtomicBoolean(), new AtomicBoolean(), new AtomicBoolean())
        );

        assertThatThrownBy(() -> streamer.streamAsync(Delivery.BUFFERED).stream(request))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("sse.async-enabled=true");
    }

    @Test
    void streamAsyncSupportsPauseBeforeStartResumeAndOrderPreservation() throws Exception {
        var engine = new StreamingEngine(4, 4, 100);
        var registry = new StreamRegistry();
        var streamer = new DefaultStreamer(engine, registry, true);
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
                .autoStart(false)
                .build();

        StreamingFuture future = streamer.streamAsync(Delivery.STRICT).stream(request);
        assertThat(future.sseState()).isEqualTo(StreamingState.READY);

        assertThat(future.pause()).isTrue();
        assertThat(future.sseState()).isEqualTo(StreamingState.PAUSED);
        assertThat(future.start()).isTrue();
        assertThat(future.sseState()).isEqualTo(StreamingState.PAUSED);
        assertThat(collected).isEmpty();

        assertThat(future.resume()).isTrue();
        assertThat(firstDelivered.await(5, TimeUnit.SECONDS)).isTrue();

        StreamResult result = future.get(5, TimeUnit.SECONDS);
        assertThat(result.outcome()).isEqualTo(Outcome.COMPLETED);
        assertThat(collected).containsExactly("1", "2", "3", "4");
        assertThat(doneCalled).isTrue();
        assertThat(future.sseState()).isEqualTo(StreamingState.CLOSED);
        assertThat(engine.activeStreams()).isZero();
    }

    @Test
    void maxPauseDurationAutoStopsPausedSession() throws Exception {
        var engine = new StreamingEngine(
                2,
                mode -> ModeParameter.builder()
                        .queueCapacity(1)
                        .heartbeatInterval(Duration.ofMillis(20))
                        .maxPauseDuration(Duration.ofMillis(120))
                        .maxDuration(Duration.ofSeconds(10))
                        .build(),
                DeliveryFactoryProvider.defaults()
        );
        var registry = new StreamRegistry();
        var streamer = new DefaultStreamer(engine, registry, true);
        var cancelled = new AtomicBoolean(false);

        StreamRequest<String, String> request = StreamRequest.builder(
                        () -> StreamSources.of(Stream.of("a", "b")),
                        s -> s,
                        new RecordingOutput(new CopyOnWriteArrayList<>(), new AtomicBoolean(), new AtomicBoolean(), new AtomicBoolean())
                )
                .autoStart(false)
                .onCancel(() -> cancelled.set(true))
                .build();

        StreamingFuture future = streamer.streamAsync(Delivery.STRICT).stream(request);
        assertThat(future.pause()).isTrue();
        assertThat(future.start()).isTrue();

        StreamResult result = future.get(5, TimeUnit.SECONDS);
        assertThat(result.outcome()).isEqualTo(Outcome.CANCELLED);
        assertThat(cancelled).isTrue();
        assertThat(engine.activeStreams()).isZero();
    }

    @Test
    void shutdownAndAwaitTerminationDrainsActiveStreams() throws Exception {
        var engine = new StreamingEngine(2, 4, 50);
        var registry = new StreamRegistry();
        var streamer = new DefaultStreamer(engine, registry, true);
        var started = new CountDownLatch(1);
        var emitted = new AtomicInteger();

        StreamRequest<Integer, String> request = StreamRequest.builder(
                        () -> StreamSources.of(Stream.generate(() -> {
                            started.countDown();
                            return emitted.incrementAndGet();
                        })),
                        i -> "tick-" + i,
                        new RecordingOutput(new CopyOnWriteArrayList<>(), new AtomicBoolean(), new AtomicBoolean(), new AtomicBoolean())
                )
                .build();

        StreamingFuture future = streamer.streamAsync(Delivery.BUFFERED).stream(request);
        assertThat(started.await(5, TimeUnit.SECONDS)).isTrue();

        engine.shutdown();
        assertThat(engine.awaitTermination(Duration.ofSeconds(5))).isTrue();
        assertThat(future.get(5, TimeUnit.SECONDS).outcome()).isEqualTo(Outcome.CANCELLED);
        assertThat(engine.activeStreams()).isZero();
    }

    @Test
    void streamAsyncEndCancelsAndInvokesOnCancel() throws Exception {
        var engine = new StreamingEngine(2, 2, 100);
        var registry = new StreamRegistry();
        var streamer = new DefaultStreamer(engine, registry, true);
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

        StreamingFuture future = streamer.streamAsync(Delivery.BUFFERED).stream(request);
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
        var engine = new StreamingEngine(1, 2, 100);
        var registry = new StreamRegistry();
        var streamer = new DefaultStreamer(engine, registry, true);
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

        StreamingFuture first = streamer.streamAsync(Delivery.STRICT).stream(blocking);
        assertThat(openedFirst.await(5, TimeUnit.SECONDS)).isTrue();

        StreamRequest<String, String> second = StreamRequest.of(
                () -> StreamSources.of(Stream.of("rejected")),
                s -> s,
                new RecordingOutput(new CopyOnWriteArrayList<>(), new AtomicBoolean(), new AtomicBoolean(), new AtomicBoolean())
        );
        assertThatThrownBy(() -> streamer.streamSync(Delivery.BUFFERED).stream(second))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("at capacity");

        releaseFirst.countDown();
        assertThat(first.get(5, TimeUnit.SECONDS).outcome()).isEqualTo(Outcome.COMPLETED);
        assertThat(engine.activeStreams()).isZero();
    }

    @Test
    void sourceFailureCompletesWithFailedOutcome() {
        var engine = new StreamingEngine(2, 4, 100);
        var registry = new StreamRegistry();
        var streamer = new DefaultStreamer(engine, registry);
        var failedCalled = new AtomicBoolean(false);

        StreamRequest<String, String> request = StreamRequest.of(
                () -> {
                    throw new IllegalArgumentException("boom");
                },
                s -> s,
                new RecordingOutput(new CopyOnWriteArrayList<>(), new AtomicBoolean(), new AtomicBoolean(), failedCalled)
        );

        StreamResult result = streamer.streamSync(Delivery.BUFFERED).stream(request);
        assertThat(result.outcome()).isEqualTo(Outcome.FAILED);
        assertThat(result.error()).isInstanceOf(IllegalArgumentException.class).hasMessage("boom");
        assertThat(failedCalled).isTrue();
    }

    @Test
    void abstractFactoryAndCompositeListenerWorkAsExpected() {
        var provider = DeliveryFactoryProvider.defaults();
        assertThat(provider.forMode(Delivery.STRICT)).isSameAs(StrictChannelFactory.INSTANCE);
        assertThat(provider.forMode(Delivery.BUFFERED)).isSameAs(BufferedChannelFactory.INSTANCE);

        var calls = new AtomicInteger();
        StreamListener l1 = new StreamListener() {
            @Override
            public void opened() {
                calls.incrementAndGet();
            }
        };
        StreamListener l2 = new StreamListener() {
            @Override
            public void opened() {
                calls.incrementAndGet();
            }
        };
        StreamListener composite = CompositeStreamListener.of(StreamListener.NONE, l1, l2);
        composite.opened();
        assertThat(calls).hasValue(2);
    }

    @Test
    void completedFutureDetachesSessionAndCachesFinalState() throws Exception {
        var engine = new StreamingEngine(2, 4, 100);
        var registry = new StreamRegistry();
        var streamer = new DefaultStreamer(engine, registry, true);

        StreamingFuture future = streamer.streamAsync(Delivery.STRICT)
                .stream(StreamRequest.of(
                        () -> StreamSources.of(Stream.of("x", "y")),
                        s -> s,
                        new RecordingOutput(new CopyOnWriteArrayList<>(), new AtomicBoolean(), new AtomicBoolean(), new AtomicBoolean())
                ));

        StreamResult result = future.get(5, TimeUnit.SECONDS);
        assertThat(result.outcome()).isEqualTo(Outcome.COMPLETED);
        assertThat(future.isDetached()).isTrue();
        assertThat(future.sseState()).isEqualTo(StreamingState.CLOSED);
        assertThat(future.produced()).isEqualTo(2);
        assertThat(future.consumed()).isEqualTo(2);
        assertThat(future.start()).isFalse();
        assertThat(future.pause()).isFalse();
        assertThat(future.resume()).isFalse();
        assertThat(future.end()).isFalse();
    }

    @Test
    void endBeforeStartClosesOutputOnceCancelsAndDetachesFuture() throws Exception {
        var engine = new StreamingEngine(1, 2, 100);
        var registry = new StreamRegistry();
        var streamer = new DefaultStreamer(engine, registry, true);
        var closeCount = new AtomicInteger();
        var cancelCount = new AtomicInteger();

        StreamOutput<String> out = new StreamOutput<>() {
            @Override
            public void data(String event) {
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
                closeCount.incrementAndGet();
            }
        };

        StreamingFuture future = streamer.streamAsync(Delivery.STRICT)
                .stream(StreamRequest.builder(
                                () -> StreamSources.of(Stream.of("never-opened")),
                                s -> s,
                                out
                        )
                        .autoStart(false)
                        .onCancel(cancelCount::incrementAndGet)
                        .build());

        assertThat(future.end()).isTrue();
        assertThat(future.end()).isFalse();
        StreamResult result = future.get(5, TimeUnit.SECONDS);
        assertThat(result.outcome()).isEqualTo(Outcome.CANCELLED);
        assertThat(closeCount).hasValue(1);
        assertThat(cancelCount).hasValue(1);
        assertThat(future.isDetached()).isTrue();
        assertThat(engine.activeStreams()).isZero();
        assertThat(registry.activeCount()).isZero();
    }

    @Test
    void duplicateActiveStreamIdFailsWithoutLeakingPermitOrOverwritingSession() throws Exception {
        var engine = new StreamingEngine(2, 4, 100);
        var registry = new StreamRegistry();
        var streamer = new DefaultStreamer(engine, registry, true);
        var opened = new CountDownLatch(1);
        var release = new CountDownLatch(1);

        StreamRequest<String, String> firstReq = StreamRequest.builder(
                        () -> {
                            opened.countDown();
                            release.await();
                            return StreamSources.of(Stream.of("ok"));
                        },
                        s -> s,
                        new RecordingOutput(new CopyOnWriteArrayList<>(), new AtomicBoolean(), new AtomicBoolean(), new AtomicBoolean())
                )
                .streamId("dup-id")
                .build();

        StreamingFuture first = streamer.streamAsync(Delivery.BUFFERED).stream(firstReq);
        assertThat(opened.await(5, TimeUnit.SECONDS)).isTrue();

        StreamRequest<String, String> dupReq = StreamRequest.builder(
                        () -> StreamSources.of(Stream.of("dup")),
                        s -> s,
                        new RecordingOutput(new CopyOnWriteArrayList<>(), new AtomicBoolean(), new AtomicBoolean(), new AtomicBoolean())
                )
                .streamId("dup-id")
                .build();

        assertThatThrownBy(() -> streamer.streamSync(Delivery.BUFFERED).stream(dupReq))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("dup-id");

        // Permit from rejected duplicate MUST have been released; only first session remains active.
        assertThat(engine.activeStreams()).isEqualTo(1);
        assertThat(registry.activeCount()).isEqualTo(1);

        release.countDown();
        assertThat(first.get(5, TimeUnit.SECONDS).outcome()).isEqualTo(Outcome.COMPLETED);
        assertThat(engine.activeStreams()).isZero();
        assertThat(registry.activeCount()).isZero();
    }

    @Test
    void maxDurationAutoStopsIdleStreamWithoutWaitingForHeartbeat() throws Exception {
        var engine = new StreamingEngine(
                2,
                mode -> ModeParameter.builder()
                        .queueCapacity(1)
                        .heartbeatInterval(Duration.ofSeconds(10))
                        .maxPauseDuration(Duration.ofMinutes(5))
                        .maxDuration(Duration.ofMillis(120))
                        .build(),
                DeliveryFactoryProvider.defaults()
        );
        var registry = new StreamRegistry();
        var streamer = new DefaultStreamer(engine, registry, true);
        var cancelled = new AtomicBoolean(false);
        var heartbeats = new AtomicInteger();

        Source<String> idleSource = new AbstractSource<>() {
            @Override
            protected @Nullable String receiveItem() throws InterruptedException {
                Thread.sleep(10_000);
                return null;
            }

            @Override
            protected void handleClose(@Nullable Throwable failure) {
            }
        };

        StreamOutput<String> out = new StreamOutput<>() {
            @Override
            public void data(String event) {
            }

            @Override
            public void heartbeat() {
                heartbeats.incrementAndGet();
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
        };

        StreamingFuture future = streamer.streamAsync(Delivery.STRICT)
                .stream(StreamRequest.builder(() -> idleSource, s -> s, out)
                        .onCancel(() -> cancelled.set(true))
                        .build());

        StreamResult result = future.get(2, TimeUnit.SECONDS);
        assertThat(result.outcome()).isEqualTo(Outcome.CANCELLED);
        assertThat(cancelled).isTrue();
        assertThat(heartbeats).hasValue(0);
        assertThat(engine.activeStreams()).isZero();
        assertThat(registry.activeCount()).isZero();
    }

    @Test
    void pauseDeliversStateChangedImmediatelyWhenSourceIsIdle() throws Exception {
        var engine = new StreamingEngine(
                2,
                mode -> ModeParameter.builder()
                        .queueCapacity(1)
                        .heartbeatInterval(Duration.ofSeconds(10))
                        .maxPauseDuration(Duration.ofMinutes(5))
                        .maxDuration(Duration.ofMinutes(5))
                        .build(),
                DeliveryFactoryProvider.defaults()
        );
        var registry = new StreamRegistry();
        var streamer = new DefaultStreamer(engine, registry, true);
        var readingStarted = new CountDownLatch(1);
        var pausedEventSent = new CountDownLatch(1);
        var heartbeats = new AtomicInteger();

        Source<String> idleSource = new AbstractSource<>() {
            @Override
            protected @Nullable String receiveItem() throws InterruptedException {
                readingStarted.countDown();
                Thread.sleep(10_000);
                return null;
            }

            @Override
            protected void handleClose(@Nullable Throwable failure) {
            }
        };

        StreamOutput<String> out = new StreamOutput<>() {
            @Override
            public void stateChanged(StreamingState state) {
                if (state == StreamingState.PAUSED) {
                    pausedEventSent.countDown();
                }
            }

            @Override
            public void data(String event) {
            }

            @Override
            public void heartbeat() {
                heartbeats.incrementAndGet();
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
        };

        StreamingFuture future = streamer.streamAsync(Delivery.STRICT)
                .stream(StreamRequest.of(() -> idleSource, s -> s, out));

        assertThat(readingStarted.await(5, TimeUnit.SECONDS)).isTrue();
        Thread.sleep(30); // Ensure writer is blocked in channel.poll(10s).

        assertThat(future.pause()).isTrue();
        assertThat(pausedEventSent.await(1, TimeUnit.SECONDS)).isTrue();
        assertThat(heartbeats).hasValue(0);

        future.end();
        assertThat(future.get(5, TimeUnit.SECONDS).outcome()).isEqualTo(Outcome.CANCELLED);
        assertThat(engine.activeStreams()).isZero();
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
