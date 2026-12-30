package org.github.sse.autoconfigure.web;

import jakarta.servlet.http.HttpServletRequest;
import org.github.sse.core.api.Delivery;
import org.springframework.http.CacheControl;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.web.server.ResponseStatusException;
import org.springframework.web.servlet.mvc.method.annotation.SseEmitter;

import java.util.Objects;

/**
 * Helper utilities for building Spring MVC SSE responses with standard SDK headers.
 */
public final class StreamingMvcSupport {

    public static final String HEADER_STREAM_ID = "X-Stream-Id";
    public static final String HEADER_SSE_MODE = "X-Sse-Mode";
    public static final String HEADER_QUEUE_CAPACITY = "X-Sse-Queue-Capacity";
    public static final String HEADER_ACCEL_BUFFERING = "X-Accel-Buffering";

    private StreamingMvcSupport() {
    }

    /**
     * Resolves {@link Delivery} from the {@code mode} query parameter, falling back to {@code defaultMode}.
     */
    public static Delivery resolveDelivery(HttpServletRequest request, Delivery defaultMode) {
        Objects.requireNonNull(request, "request must not be null");
        Objects.requireNonNull(defaultMode, "defaultMode must not be null");
        String mode = request.getParameter("mode");
        if (mode == null) {
            return defaultMode;
        }
        if (mode.equalsIgnoreCase("buffered")) {
            return Delivery.BUFFERED;
        }
        if (mode.equalsIgnoreCase("strict")) {
            return Delivery.STRICT;
        }
        throw new ResponseStatusException(HttpStatus.BAD_REQUEST, "mode must be buffered or strict");
    }

    /**
     * Wraps an {@link SseEmitter} in a standard {@code text/event-stream} response with SDK headers.
     */
    public static ResponseEntity<SseEmitter> toResponse(
            String streamId,
            Delivery delivery,
            int queueCapacity,
            SseEmitter emitter
    ) {
        Objects.requireNonNull(streamId, "streamId must not be null");
        Objects.requireNonNull(delivery, "delivery must not be null");
        Objects.requireNonNull(emitter, "emitter must not be null");
        return ResponseEntity.ok()
                .contentType(MediaType.TEXT_EVENT_STREAM)
                .cacheControl(CacheControl.noCache())
                .header(HEADER_STREAM_ID, streamId)
                .header(HEADER_SSE_MODE, delivery.name())
                .header(HEADER_QUEUE_CAPACITY, String.valueOf(queueCapacity))
                .header(HEADER_ACCEL_BUFFERING, "no")
                .body(emitter);
    }
}
