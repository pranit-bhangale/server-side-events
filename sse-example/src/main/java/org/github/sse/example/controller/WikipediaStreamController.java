package org.github.sse.example.controller;

import jakarta.servlet.http.HttpServletRequest;
import org.github.sse.autoconfigure.config.SseProperties;
import org.github.sse.autoconfigure.web.SseMvcSupport;
import org.github.sse.core.api.Delivery;
import org.github.sse.example.model.StreamControlResponse;
import org.github.sse.example.service.WikipediaStreamService;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.servlet.mvc.method.annotation.SseEmitter;

import java.util.Map;
import java.util.Objects;

/**
 * REST and SSE endpoints for the Wikipedia live-edits demo UI.
 */
@RestController
@RequestMapping("/api/streams")
public class WikipediaStreamController {

    private final WikipediaStreamService service;
    private final SseProperties properties;

    public WikipediaStreamController(WikipediaStreamService service, SseProperties properties) {
        this.service = Objects.requireNonNull(service, "service must not be null");
        this.properties = Objects.requireNonNull(properties, "properties must not be null");
    }

    @GetMapping("/wikipedia/sync")
    public ResponseEntity<SseEmitter> streamSync(
            @RequestParam(defaultValue = "enwiki") String wiki,
            HttpServletRequest request
    ) {
        Delivery delivery = SseMvcSupport.resolveDelivery(request, properties.defaultMode());
        return service.streamSync(wiki, delivery);
    }

    @GetMapping("/wikipedia/async")
    public ResponseEntity<SseEmitter> streamAsync(
            @RequestParam(defaultValue = "enwiki") String wiki,
            @RequestParam(defaultValue = "true") boolean autoStart,
            HttpServletRequest request
    ) {
        Delivery delivery = SseMvcSupport.resolveDelivery(request, properties.defaultMode());
        return service.streamAsync(wiki, delivery, autoStart);
    }

    @PostMapping("/{streamId}/start")
    public StreamControlResponse start(@PathVariable String streamId) {
        return service.start(streamId);
    }

    @PostMapping("/{streamId}/pause")
    public StreamControlResponse pause(@PathVariable String streamId) {
        return service.pause(streamId);
    }

    @PostMapping("/{streamId}/resume")
    public StreamControlResponse resume(@PathVariable String streamId) {
        return service.resume(streamId);
    }

    @PostMapping("/{streamId}/end")
    public StreamControlResponse end(@PathVariable String streamId) {
        return service.end(streamId);
    }

    @GetMapping("/{streamId}/state")
    public StreamControlResponse state(@PathVariable String streamId) {
        return service.state(streamId);
    }

    @GetMapping("/active")
    public Map<String, Object> active() {
        return Map.of(
                "activeStreams", service.activeStreams(),
                "asyncEnabled", properties.asyncEnabled(),
                "defaultMode", properties.defaultMode().name(),
                "queueCapacity", properties.queueCapacity(),
                "heartbeatInterval", properties.heartbeatInterval().toString()
        );
    }
}
