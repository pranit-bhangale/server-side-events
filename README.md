# server-side-events

Reusable **Java 25** + **Spring Boot 4.2.0** multi-module SSE SDK running on virtual threads with JSpecify `@NullMarked` null-safety across every package.

## Modules

- `sse-core` — Framework-free engine (`SseEngine`), virtual-thread producer/writer pipeline, `SseStreamer` (exactly 2 abstract methods: `streamSync` and `streamAsync`), `SseFuture` (`CompletableFuture<StreamResult>` with `start`, `pause`, `resume`, `end`), `StreamSources` (wrapping `io.spring.streamsource:stream-source:0.8.0`), `StreamRegistry`, and `StreamLogger`.
- `sse-autoconfigure` — Spring Boot 4.2.0 auto-configuration (`SseAutoConfiguration`, `SseProperties`, `SseLifecycleManager`) and optional Spring MVC helpers (`EmitterOutput`, `SseMvcSupport`).
- `sse-logging` — Optional AspectJ/Spring AOP logging module (`SseLoggingAutoConfiguration`, `SseStreamLoggingAspect`, `@StreamLog` using Java 25 `ScopedValue`). Disabled by default (`sse.logging.enabled=false`).
- `sse-spring-boot-starter` — Starter POM bundling `sse-core`, `sse-autoconfigure`, and `sse-logging`.

## Configuration

Synchronous mode is the default and AOP logging is disabled by default. Enable them explicitly:

```yaml
sse:
  enabled: true
  async-enabled: false
  max-connection: 1000
  queue-capacity: 256
  heartbeat-interval: 15s
  max-duration: 30m
  default-mode: buffered # buffered | strict
  events:
    done-name: done
    error-name: stream-error
    error-message: stream failed
    heartbeat-comment: hb
  logging:
    enabled: false       # opt-in AOP logging
    items: false         # log per-item produced/consumed sequence numbers
    log-errors: true
    logger-name: sse.stream
```

## Public API (`SseStreamer`)

```java
public interface SseStreamer {
    <T, E> StreamResult streamSync(StreamRequest<T, E> request);
    <T, E> SseFuture streamAsync(StreamRequest<T, E> request);
}
```

### Sync (default)

```java
StreamResult result = sseStreamer.streamSync(
        StreamRequest.of(
                () -> StreamSources.of(Stream.of("a", "b", "c")),
                value -> SseEmitter.event().data(value),
                new EmitterOutput(emitter)
        )
);
```

### Async (`sse.async-enabled=true`)

```java
SseFuture future = sseStreamer.streamAsync(
        StreamRequest.builder(
                () -> StreamSources.lines(inputStream),
                line -> SseEmitter.event().data(line),
                new EmitterOutput(emitter)
        )
        .delivery(Delivery.STRICT)
        .autoStart(false)
        .build()
);

future.start();
future.pause();
future.resume();
future.end(); // or future.cancel(true)
```

## Build

```bash
mvn clean verify
```
