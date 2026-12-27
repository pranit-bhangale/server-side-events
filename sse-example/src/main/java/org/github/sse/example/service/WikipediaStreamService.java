package org.github.sse.example.service;

import org.github.sse.autoconfigure.config.SseProperties;
import org.github.sse.autoconfigure.web.EmitterOutput;
import org.github.sse.autoconfigure.web.SseMvcSupport;
import org.github.sse.core.api.Delivery;
import org.github.sse.core.api.SseFuture;
import org.github.sse.core.api.SseState;
import org.github.sse.core.api.SseStreamer;
import org.github.sse.core.api.StreamRequest;
import org.github.sse.core.engine.StreamRegistry;
import org.github.sse.example.client.WikipediaClient;
import org.github.sse.example.model.StreamControlResponse;
import org.github.sse.example.model.WikipediaEdit;
import org.github.sse.logging.annotation.StreamLog;
import org.jspecify.annotations.Nullable;
import org.springframework.http.ResponseEntity;
import org.springframework.stereotype.Service;
import org.springframework.web.servlet.mvc.method.annotation.SseEmitter;

import java.io.InputStream;
import java.util.Objects;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Demonstrates every SDK feature against the live Wikimedia recent-change feed:
 * both synchronous ({@link SseStreamer#streamSync}) and asynchronous
 * ({@link SseStreamer#streamAsync}) streaming on virtual threads, {@link SseFuture}
 * lifecycle controls ({@code start}, {@code pause}, {@code resume}, {@code end}),
 * {@link Delivery#BUFFERED} and {@link Delivery#STRICT} modes, and AOP {@link StreamLog}.
 */
@Service
public class WikipediaStreamService {

    private final SseStreamer streamer;
    private final StreamRegistry registry;
    private final SseProperties properties;
    private final WikipediaClient wikipediaClient;
    private final ConcurrentHashMap<String, SseFuture> futures = new ConcurrentHashMap<>();

    public WikipediaStreamService(
            SseStreamer streamer,
            StreamRegistry registry,
            SseProperties properties,
            WikipediaClient wikipediaClient
    ) {
        this.streamer = Objects.requireNonNull(streamer, "streamer must not be null");
        this.registry = Objects.requireNonNull(registry, "registry must not be null");
        this.properties = Objects.requireNonNull(properties, "properties must not be null");
        this.wikipediaClient = Objects.requireNonNull(wikipediaClient, "wikipediaClient must not be null");
    }

    /**
     * Streams synchronously on a virtual thread so the HTTP response returns immediately with
     * {@code X-Stream-Id}, {@code X-Sse-Mode}, and {@code X-Sse-Queue-Capacity} headers.
     */
    @StreamLog(value = "wikipedia-sync", items = true)
    public ResponseEntity<SseEmitter> streamSync(String wiki, Delivery delivery) {
        String streamId = UUID.randomUUID().toString();
        var emitter = createEmitter();
        var request = buildRequest(streamId, wiki, delivery, emitter, true);

        emitter.onCompletion(() -> registry.end(streamId));
        emitter.onError(ex -> registry.end(streamId));
        emitter.onTimeout(() -> {
            registry.end(streamId);
            EmitterOutput.safeComplete(emitter);
        });

        Thread.ofVirtual()
                .name("sse-sync-runner-" + streamId)
                .start(() -> streamer.streamSync(request));

        return SseMvcSupport.toResponse(streamId, delivery, queueCapacity(delivery), emitter);
    }

    /**
     * Streams asynchronously via {@link SseStreamer#streamAsync(StreamRequest)} and stores
     * the returned {@link SseFuture} for {@code start}, {@code pause}, {@code resume}, and {@code end}.
     */
    @StreamLog(value = "wikipedia-async", items = true)
    public ResponseEntity<SseEmitter> streamAsync(String wiki, Delivery delivery, boolean autoStart) {
        String streamId = UUID.randomUUID().toString();
        var emitter = createEmitter();
        var request = buildRequest(streamId, wiki, delivery, emitter, autoStart);

        SseFuture future = streamer.streamAsync(request);
        futures.put(streamId, future);
        future.whenComplete((result, error) -> futures.remove(streamId));

        emitter.onCompletion(future::end);
        emitter.onError(ex -> future.end());
        emitter.onTimeout(() -> {
            future.end();
            EmitterOutput.safeComplete(emitter);
        });

        return SseMvcSupport.toResponse(streamId, delivery, queueCapacity(delivery), emitter);
    }

    public StreamControlResponse start(String streamId) {
        SseFuture future = futures.get(streamId);
        boolean ok = future != null && future.start();
        return controlResponse(streamId, "start", ok);
    }

    public StreamControlResponse pause(String streamId) {
        SseFuture future = futures.get(streamId);
        boolean ok = (future != null) ? future.pause() : registry.pause(streamId);
        return controlResponse(streamId, "pause", ok);
    }

    public StreamControlResponse resume(String streamId) {
        SseFuture future = futures.get(streamId);
        boolean ok = (future != null) ? future.resume() : registry.resume(streamId);
        return controlResponse(streamId, "resume", ok);
    }

    public StreamControlResponse end(String streamId) {
        SseFuture future = futures.get(streamId);
        boolean ok = (future != null) ? future.end() : registry.end(streamId);
        return controlResponse(streamId, "end", ok);
    }

    public StreamControlResponse state(String streamId) {
        SseFuture future = futures.get(streamId);
        @Nullable SseState current = (future != null)
                ? future.sseState()
                : registry.state(streamId).orElse(null);
        return StreamControlResponse.builder(streamId, "state")
                .success(current != null)
                .state(current)
                .activeStreams(registry.activeCount())
                .build();
    }

    public int activeStreams() {
        return registry.activeCount();
    }

    private StreamRequest<WikipediaEdit, SseEmitter.SseEventBuilder> buildRequest(
            String streamId,
            String wiki,
            Delivery delivery,
            SseEmitter emitter,
            boolean autoStart
    ) {
        var streamRef = new AtomicReference<@Nullable InputStream>();
        var output = EmitterOutput.builder(emitter)
                .events(properties.events())
                .build();
        return StreamRequest.builder(
                        () -> wikipediaClient.edits(wiki, streamRef),
                        edit -> SseEmitter.event()
                                .id(edit.id())
                                .name("edit")
                                .data(edit),
                        output
                )
                .streamId(streamId)
                .delivery(delivery)
                .autoStart(autoStart)
                .onCancel(() -> WikipediaClient.closeQuietly(streamRef))
                .build();
    }

    private StreamControlResponse controlResponse(String streamId, String action, boolean success) {
        SseFuture future = futures.get(streamId);
        @Nullable SseState current = (future != null)
                ? future.sseState()
                : registry.state(streamId).orElse(null);
        return StreamControlResponse.builder(streamId, action)
                .success(success)
                .state(current)
                .activeStreams(registry.activeCount())
                .build();
    }

    private SseEmitter createEmitter() {
        return new SseEmitter(properties.maxDuration().toMillis());
    }

    private int queueCapacity(Delivery delivery) {
        return (delivery == Delivery.STRICT) ? 1 : properties.queueCapacity();
    }
}
