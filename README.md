# Server-Sent Events (SSE) SDK

A reusable, production-safe **Java 25** and **Spring Boot 4.2.0** multi-module Server-Sent Events (SSE) SDK for streaming real-time data with **virtual threads**, **explicit backpressure**, **zero-loss pause/resume**, and **predictable lifecycle control**.

![Java 25](https://img.shields.io/badge/Java-25-orange)
![Spring Boot 4.2.0](https://img.shields.io/badge/Spring%20Boot-4.2.0-brightgreen)
![Null Safety](https://img.shields.io/badge/Null--Safety-JSpecify%20%40NullMarked-blue)
![Lombok](https://img.shields.io/badge/Lombok-Zero-lightgrey)

[Why This SDK](#why-this-sdk--how-it-is-built) · [Features](#key-features) · [Modules](#module-architecture--responsibilities) · [Quick Start](#quick-start--fluent-api) · [Thread Pipeline](#virtual-thread-pipeline-architecture) · [Lifecycle](#lifecycle-mechanism-start-pause-resume-end-closed) · [Configuration](#complete-yaml-configuration-reference) · [Example App](#example-application)

---

## Table of Contents

1. [Why This SDK & How It Is Built](#why-this-sdk--how-it-is-built)
2. [Key Features](#key-features)
3. [Module Architecture & Responsibilities](#module-architecture--responsibilities)
4. [Quick Start & Fluent API](#quick-start--fluent-api)
5. [Delivery Modes (`STRICT` vs `BUFFERED`)](#delivery-modes-strict-vs-buffered)
6. [Virtual-Thread Pipeline Architecture](#virtual-thread-pipeline-architecture)
7. [Lifecycle Mechanism (`start`, `pause`, `resume`, `end`, `CLOSED`)](#lifecycle-mechanism-start-pause-resume-end-closed)
8. [Memory, Resource-Leak & Concurrency Guarantees](#memory-resource-leak--concurrency-guarantees)
9. [Complete YAML Configuration Reference](#complete-yaml-configuration-reference)
10. [Spring MVC Integration](#spring-mvc-integration)
11. [Opt-in AOP Logging (`sse-logging`)](#opt-in-aop-logging-sse-logging)
12. [Graceful Shutdown & Core-Level Timeouts](#graceful-shutdown--core-level-timeouts)
13. [Example Application](#example-application)

---

## Why This SDK & How It Is Built

**Why this SDK exists:**
* Raw `SseEmitter` setups mix upstream reading, buffering, socket writes, timeouts, and cleanup into fragile controller loops.
* This SDK turns SSE streaming into a **reusable, bounded, lifecycle-aware pipeline** where callers only supply a `Source`, a `mapper`, and a `StreamOutput`.

**How it is built:**
* **Framework-free Java 25 core (`sse-core`):** Zero Spring, servlet, Lombok, or logging dependencies — usable in both Spring Boot and plain Java services.
* **Virtual-thread-per-stage execution:** Every session runs on two lightweight virtual threads (`sse-producer-<id>` and `sse-writer-<id>`) so slow clients never stall upstream reads in an uncontrolled way.
* **Single-lock sealed channel:** Producer and writer communicate through a single-`ReentrantLock` `DeliveryChannel<E>` carrying sealed `StreamItem<E>` messages (`Data`, `Done`, `Failed`, `Stop`) — no split-lock races, no unchecked casts.
* **Core-enforced safety:** Admission limits, `maxDuration`, and `maxPauseDuration` run directly inside the engine with zero extra timer threads.
* **Null-safe & modern API:** JSpecify `@NullMarked` throughout, fluent Java 25 builders, and `ScopedValue`-based logging context.
* **Centralized Spring Boot 4.2.0 auto-configuration:** All `@ConfigurationProperties` and auto-configurations live solely in `sse-autoconfigure`.

---

## Key Features

* **Explicit, Fluent API (No Hidden Default Mode):** Callers choose `Delivery.STRICT` or `Delivery.BUFFERED` explicitly:
  ```java
  StreamResult result    = streamer.streamSync(Delivery.STRICT).stream(request);
  StreamingFuture future = streamer.streamAsync(Delivery.BUFFERED).stream(request);
  ```
* **Two-Virtual-Thread Pipeline per Session:** Dedicated producer (`sse-producer-<id>`) and writer (`sse-writer-<id>`) virtual threads decouple upstream blocking reads from client socket writes.
* **Single-Lock, Type-Safe Backpressure:** Sealed `StreamItem<E>` messages (`Data`, `Done`, `Failed`, `Stop`) flow through a single-lock `DeliveryChannel<E>` — eliminating split-lock races and unchecked casts.
* **True `pause()` / `resume()` Without Data Loss:** Pausing suspends both producer and writer without closing the upstream `Source`. Any in-flight/buffered items are preserved in exact FIFO order and delivered first on resume. Immediate `channel.wakeup()` delivers `PAUSED` state frames without waiting for the heartbeat interval.
* **Leak-Free `StreamingFuture`:** Extends `CompletableFuture<StreamResult>` and **detaches its internal session handle immediately** on `complete`, `completeExceptionally`, or `cancel`, so retaining a completed future never leaks the session, emitter, source, or channel.
* **Core-Level `maxDuration` & `maxPauseDuration`:** Enforced directly inside `StreamingSession` with zero extra threads or scheduled timers — works identically for both web and non-web callers.
* **Separate `strict` & `buffered` Configuration:** `STRICT` enforces `queue-capacity == 1` (fails fast on any other value); `BUFFERED` defaults to `256`.
* **Centralized Auto-Configuration:** All Spring Boot auto-configurations and `@ConfigurationProperties` live solely in `sse-autoconfigure`.
* **Opt-In Spring Boot 4.2.0 AOP Logging:** Disabled by default (`sse.logging.enabled=false`); uses Java 25 `ScopedValue` and `CompositeStreamListener` with zero overhead when off.
* **Graceful Spring Shutdown:** Drains active sessions cleanly via `SmartLifecycle` before server exit.

---

## Module Architecture & Responsibilities

```text
server-side-events/
├── sse-core/                  # Framework-free pure Java 25 engine & public API
├── sse-logging/               # Pure opt-in AspectJ/AOP logging aspect & annotation
├── sse-autoconfigure/         # ALL Spring Boot 4.2.0 auto-configs, properties & MVC adapters
└── sse-spring-boot-starter/   # Convenience starter bundling core + autoconfigure + logging
```

| Module | Dependencies | Responsibilities |
| --- | --- | --- |
| **`sse-core`** | `stream-source`, `jspecify` (no Spring, no Lombok, no logging) | • Public fluent API (`Streamer`, `StreamRequest`, `StreamResult`, `StreamingFuture`, `StreamingState`, `Delivery`, `Outcome`)<br>• Single-lock channels & factories (`StreamItem`, `DeliveryChannel`, `BufferedDeliveryChannel`, `StrictDeliveryChannel`, `StreamingChannelFactory`, `StrictChannelFactory`, `BufferedChannelFactory`, `DeliveryFactoryProvider`)<br>• Engine & lifecycle (`StreamingEngine`, `StreamingSession`, `SessionStateMachine`, `StreamAdmissionControl`, `ModeParameter`, `DefaultStreamer`, `StreamRegistry`, `StreamOutput`, `StreamListener`, `CompositeStreamListener`)<br>• Source adapters (`StreamSources`: `lines`, `of(Stream)`, `of(Iterator)`) |
| **`sse-logging`** | `sse-core`, `spring-boot-starter-aspectj`, `slf4j-api` | • `@Streaming` annotation<br>• `StreamLogContext` (`ScopedValue`-based virtual-thread-safe metadata carrier)<br>• `StreamingAspect` (intercepts fluent `streamSync(mode)` / `streamAsync(mode)` stages and direct 2-arg calls)<br>• Contains **no** auto-configuration and **no** `@ConfigurationProperties` |
| **`sse-autoconfigure`** | `sse-core`, `spring-boot-autoconfigure`, optional `sse-logging`, optional `spring-boot-starter-webmvc`, optional `spring-boot-starter-aspectj` | • Single home for all Spring Boot auto-configurations (`AutoConfiguration.imports`)<br>• `StreamingAutoConfiguration` & `StreamingProperties` (`sse.*`)<br>• `LoggingAutoConfiguration` & `StreamingLoggingProperties` (`sse.logging.*`)<br>• `StreamingLifecycleManager` (`SmartLifecycle` with `shutdown()` + `awaitTermination()`)<br>• Spring MVC helpers (`EmitterOutput`, `StreamingMvcSupport`) |
| **`sse-spring-boot-starter`** | `sse-core`, `sse-autoconfigure`, `sse-logging` | Convenience Maven starter dependency for Spring Boot applications |

```mermaid
flowchart LR
    Starter["sse-spring-boot-starter"] --> Auto["sse-autoconfigure"]
    Starter --> Log["sse-logging"]
    Starter --> Core["sse-core"]
    Auto -. optional .-> Log
    Auto --> Core
    Log --> Core
```

---

## Quick Start & Fluent API

### Maven Dependency

```xml
<dependency>
    <groupId>org.github.sse</groupId>
    <artifactId>sse-spring-boot-starter</artifactId>
    <version>0.1.0-SNAPSHOT</version>
</dependency>
```

### Fluent API Flow

```mermaid
flowchart LR
    Call["streamer"] --> Sync["streamSync(Delivery)"]
    Call --> Async["streamAsync(Delivery)"]
    Sync --> Req1[".stream(request)"]
    Async --> Req2[".stream(request)"]
    Req1 --> Res["StreamResult\n(blocks caller)"]
    Req2 --> Fut["StreamingFuture\n(start / pause / resume / end)"]
```

### Public API Contract (`Streamer`)

```java
public interface Streamer {
    SyncStreamStage streamSync(Delivery mode);
    AsyncStreamStage streamAsync(Delivery mode);

    // Convenience direct overloads delegating to the fluent stages
    default <T, E> StreamResult streamSync(Delivery mode, StreamRequest<T, E> request);
    default <T, E> StreamingFuture streamAsync(Delivery mode, StreamRequest<T, E> request);

    @FunctionalInterface
    interface SyncStreamStage {
        <T, E> StreamResult stream(StreamRequest<T, E> request);
    }

    @FunctionalInterface
    interface AsyncStreamStage {
        <T, E> StreamingFuture stream(StreamRequest<T, E> request);
    }
}
```

### Synchronous Streaming (Default Enabled)

Blocks the calling thread (recommended: virtual thread) until completion, failure, or cancellation and returns a `StreamResult`:

```java
StreamRequest<String, SseEventBuilder> request = StreamRequest.builder(
        () -> StreamSources.of(Stream.of("alpha", "beta", "gamma")),
        value -> SseEmitter.event().data(value),
        EmitterOutput.builder(emitter).events(properties.events()).build()
)
.onCancel(() -> cleanupUpstream())
.build();

StreamResult result = streamer.streamSync(Delivery.BUFFERED).stream(request);
// result.outcome(), result.produced(), result.consumed(), result.duration(), result.error()
```

### Asynchronous Streaming (`sse.async-enabled=true`)

Returns a `CompletableFuture<StreamResult>`-compatible `StreamingFuture` immediately with lifecycle controls:

```java
StreamRequest<String, SseEventBuilder> request = StreamRequest.builder(
        () -> StreamSources.lines(inputStream),
        line -> SseEmitter.event().data(line),
        EmitterOutput.builder(emitter).events(properties.events()).build()
)
.autoStart(false)                    // optional: hold in READY until start()
.queueCapacity(1)                    // STRICT fails fast if != 1
.heartbeatInterval(Duration.ofSeconds(10))
.maxPauseDuration(Duration.ofMinutes(2))
.maxDuration(Duration.ofMinutes(15))
.onCancel(() -> closeQuietly(inputStream))
.build();

StreamingFuture future = streamer.streamAsync(Delivery.STRICT).stream(request);

future.start();      // READY -> RUNNING (or stays PAUSED if paused before start)
future.pause();      // RUNNING/RESUMED -> PAUSED (immediate state-event push)
future.resume();     // PAUSED -> RESUMED (exact-order continuation)
future.end();        // permanent stop -> STOPPED -> CLOSED
// or future.cancel(true) / future.thenAccept(result -> ...)
```

> **Note:** Calling `streamAsync(...)` when `sse.async-enabled=false` throws `IllegalStateException`.

---

## Delivery Modes (`STRICT` vs `BUFFERED`)

| Property | `Delivery.STRICT` | `Delivery.BUFFERED` |
| --- | --- | --- |
| **Queue Capacity** | **Always `1`** (throws `IllegalArgumentException` if overridden to anything else) | Configurable (`sse.buffered.queue-capacity`, default `256`, must be `>= 1`) |
| **Channel Implementation** | `StrictDeliveryChannel` (single-slot lockstep) | `BufferedDeliveryChannel` (bounded `ArrayDeque`) |
| **Prefetching** | **Zero prefetch** — item `k + 1` is never read until item `k` is written and acked | Up to `queueCapacity` unacknowledged items in flight |
| **Terminal Signals** | `Done` / `Failed` bypass data slot blocking | `Done` / `Failed` bypass capacity check so shutdown never deadlocks |
| **Best Used For** | Low-memory lockstep streams, ordered control feeds, expensive upstream reads | Bursty producers, high-throughput feeds, tolerating transient client latency |

---

## Virtual-Thread Pipeline Architecture

Each active session spawns exactly two virtual threads:

```mermaid
flowchart LR
    Src["Source&lt;T&gt;"] -->|receiveNext / next| P["sse-producer-&lt;id&gt;\n(Virtual Thread)"]
    P -->|awaitCredit + publish\nStreamItem&lt;E&gt;| Ch["DeliveryChannel&lt;E&gt;\n(Single ReentrantLock)"]
    Ch -->|poll / ack / wakeup| W["sse-writer-&lt;id&gt;\n(Virtual Thread)"]
    W -->|data / heartbeat\ndone / failed / stateChanged| Out["StreamOutput&lt;E&gt;\n(e.g., EmitterOutput)"]
    SM["SessionStateMachine\n(READY/RUNNING/PAUSED/RESUMED/STOPPED/CLOSED)"] -. guards .-> P
    SM -. guards .-> W
```

### Producer Thread (`sse-producer-<id>`)
* Opens `Source<T>` lazily inside `try-with-resources` (never opened if aborted/ended before `start()`).
* Waits in `stateMachine.awaitProducerActive()` (blocks when `PAUSED`).
* Acquires backpressure credit via `channel.awaitCredit()`.
* Re-checks `awaitProducerActive()`, then calls `source.receiveNext()`.
* Maps `T → E` via `mapper.apply(item)` (null rejected).
* Publishes `new StreamItem.Data<>(event)` to `DeliveryChannel`.
* Increments `produced` and invokes `listener.produced(seq)` **only after** `publish(...)` returns `true`.
* Publishes `StreamItem.Done` on clean exhaustion, or `StreamItem.Failed` on error.
* Always closes `Source<T>` and invokes `releaseThread()`.

### Consumer / Writer Thread (`sse-writer-<id>`)
* Invokes `out.opened()`.
* Flushes any pending `PAUSED` / `RESUMED` state notifications (`out.stateChanged(...)`).
* Checks core-level `maxDuration` deadline (`remainingDurationNanos`).
* Calls `stateMachine.awaitWriter(stepWait, maxPauseDuration)`:
  * Returns `STOP` if terminal.
  * Returns `PAUSE_EXPIRED` if paused longer than `maxPauseDuration` → calls `end()`.
  * Returns `HEARTBEAT` to emit keep-alive comment without dropping data.
  * Returns `ACTIVE` to poll the channel.
* Polls `pending` first, then `channel.poll(stepWait)`.
  * If woken by `channel.wakeup()` during `pause()`, skips heartbeat and loops immediately to flush `PAUSED` state frame.
* Pattern-matches the sealed `StreamItem<E>`:
  * `Stop` → exit cleanly.
  * `Data` / `Done` / `Failed` while paused → save to `pending` so exact order is preserved on resume.
  * `Done` → mark `sourceFinished = true`, `outcome = COMPLETED`, call `out.done()`, exit.
  * `Failed` → mark `sourceFinished = true`, `outcome = FAILED`, call `out.failed()`, exit.
  * `Data` → call `out.data(event)`, increment `consumed`, invoke `listener.consumed(seq)`, call `channel.ack()`.
* In `finally`: marks `STOPPED`, stops channel (clears buffer), calls `closeOutputOnce()`, runs `invokeCancelOnce()` if `!sourceFinished`, and calls `releaseThread()`.

---

## Lifecycle Mechanism (`start`, `pause`, `resume`, `end`, `CLOSED`)

```mermaid
stateDiagram-v2
    [*] --> READY
    READY --> RUNNING: start()
    READY --> PAUSED: pause() before start
    READY --> CLOSED: abort() / end()
    RUNNING --> PAUSED: pause()
    PAUSED --> RESUMED: resume()
    RESUMED --> PAUSED: pause()
    RUNNING --> STOPPED: end() / done / error / maxDuration
    RESUMED --> STOPPED: end() / done / error / maxDuration
    PAUSED --> STOPPED: end() / maxPauseDuration / maxDuration
    STOPPED --> CLOSED: both virtual threads exited
    CLOSED --> [*]
```

```mermaid
sequenceDiagram
    participant App as Caller
    participant SM as SessionStateMachine
    participant Ch as DeliveryChannel
    participant P as Producer Thread
    participant W as Writer Thread

    App->>SM: pause()
    SM->>SM: state = PAUSED, record pausedAtNanos
    SM->>Ch: wakeup() (woken = true)
    Ch-->>W: exits poll() immediately
    W->>W: flushes PAUSED state frame & saves in-flight item to pending
    P->>SM: awaitProducerActive() (blocks, Source stays open)

    App->>SM: resume()
    SM->>SM: state = RESUMED, clear pausedAtNanos
    W->>W: drains pending + queued items in FIFO order
    P->>P: reads next item from Source where it left off
```

### Exact Pause / Resume Guarantee
* **When `pause()` is called:**
  * `SessionStateMachine` switches to `PAUSED`, records `pausedAtNanos`, and signals `stateChanged`.
  * `channel.wakeup()` sets `woken = true` and signals `canConsume`, immediately waking a writer blocked in `channel.poll(...)` so `PAUSED` state events flush instantly (no waiting up to `heartbeatInterval`).
  * Producer blocks in `awaitProducerActive()` without closing `Source`. If it was already blocked inside `source.receiveNext()`, it finishes placing that single already-read item into the channel (never lost) and immediately pauses on the next iteration.
  * Writer blocks in `awaitWriter(...)` and emits only heartbeats. Any item already polled concurrently with `pause()` is stored in `pending`.
* **When `resume()` is called:**
  * `SessionStateMachine` switches to `RESUMED`, clears `pausedAtNanos`, and signals `stateChanged`.
  * Writer delivers `pending` and any remaining queued items **first, in exact FIFO order**.
  * Producer wakes and reads the exact next item from `Source` where it left off.
  * **Zero dropped items, zero duplicates, exact ordering.**

### Completion vs Cancellation
* **Normal completion (`StreamItem.Done`):** `outcome = COMPLETED`, `out.done()` sent, `sourceFinished = true` so `onCancel` is **not** called, `Source` and `StreamOutput` closed once, permits released, session removed from `StreamRegistry`, `StreamingFuture` completed and detached.
* **Stop / Error / Timeout / Disconnect:** `end()` transitions to `STOPPED`, interrupts producer (including a race guard immediately after `producerThread` assignment), runs `onCancel` at most once, closes `Source` and `StreamOutput` once, transitions to `CLOSED`, releases permits, removes from `StreamRegistry`, and completes + detaches `StreamingFuture`.

---

## Memory, Resource-Leak & Concurrency Guarantees

| Guarantee | Mechanism |
| --- | --- |
| **No dangling objects after completion** | `StreamingFuture` holds a single `volatile @Nullable Handle` wrapping the session delegates. On `complete(...)`, `completeExceptionally(...)`, or `cancel(...)`, it caches final `produced`/`consumed` counts and sets `handle = null`, immediately freeing `StreamingSession`, `Source`, `StreamOutput`, `DeliveryChannel`, and `StreamListener` for GC. |
| **No `StreamOutput` leak on pre-start cancel** | `outputClosed` (`AtomicBoolean`) guarantees `out.close()` runs **at most once** in `abort()`, pre-start `end()`, and `write()`'s `finally`. |
| **No duplicate `onCancel` invocations** | `cancelInvoked` (`AtomicBoolean`) guarantees `onCancel` runs at most once, and never on normal completion. |
| **No duplicate active `streamId` overwrite** | `StreamRegistry.register(...)` uses `ConcurrentHashMap.putIfAbsent(...)` (fails fast with `IllegalStateException`, immediately aborting the rejected session to free its permit). Closing sessions call conditional 2-arg `remove(id, session)` so an exiting session can never evict a newer one. |
| **No retained payload references after stop** | `channel.stop()` clears `ArrayDeque` / nulls `slot`; `pending` is nulled in `finally`; `producerThread` is nulled in `releaseThread()`; `sessionRef` in `DefaultStreamer` is cleared via `getAndSet(null)`. |
| **Zero-allocation admission rejection** | `StreamAdmissionControl.tryAcquire()` rejects before allocating any `DeliveryChannel`, `StreamingSession`, or virtual threads. |
| **No deadlock on full buffer** | `StreamItem.Done` and `StreamItem.Failed` bypass the data capacity check in both channels. |
| **No spurious wakeup hang** | `channel.wakeup()` uses an explicit `woken` flag reset on return/stop so `poll()` exits immediately when paused. |

---

## Complete YAML Configuration Reference

```yaml
sse:
  enabled: true                 # Master switch for StreamingAutoConfiguration
  async-enabled: false          # Must be true to allow streamer.streamAsync(...)
  max-connection: 1000          # Global concurrent SSE session permit limit
  shutdown-timeout: 10s         # Graceful drain timeout during Spring shutdown

  strict:
    queue-capacity: 1           # MUST be 1; any other value fails fast at startup
    heartbeat-interval: 15s     # Keep-alive comment interval when idle or paused
    max-duration: 30m           # Hard session lifetime (enforced in core & MVC)
    max-pause-duration: 5m      # Auto-stop if paused longer than this duration

  buffered:
    queue-capacity: 256         # Bounded read-ahead buffer capacity (must be >= 1)
    heartbeat-interval: 15s
    max-duration: 30m
    max-pause-duration: 5m

  events:
    done-name: done             # Event name sent on clean completion
    error-name: stream-error    # Event name sent on unrecoverable error
    error-message: stream failed # Generic payload (never leaks exception internals)
    heartbeat-comment: hb       # SSE comment text sent on heartbeat
    state-name: stream-state    # Event name used when emit-state-events=true
    emit-state-events: false    # Emit RUNNING / PAUSED / RESUMED state frames

  logging:
    enabled: false              # Opt-in Spring Boot 4.2.0 AOP logging
    items: false                # Log per-item PRODUCED/CONSUMED sequence numbers
    log-errors: true            # Log errors at WARN level
    logger-name: sse.stream     # SLF4J logger name
```

---

## Spring MVC Integration

`sse-autoconfigure` provides optional Spring MVC helpers (`spring-boot-starter-webmvc` is `<optional>true</optional>`):

* **`EmitterOutput`:** Implements `StreamOutput<SseEventBuilder>` with YAML-configured control event names and optional `stream-state` emission (`emit-state-events`).
* **`StreamingMvcSupport`:**
  * `resolveDelivery(HttpServletRequest, Delivery)` reads `?mode=buffered|strict`.
  * `toResponse(streamId, delivery, queueCapacity, emitter)` builds a `ResponseEntity<SseEmitter>` with `Content-Type: text/event-stream`, `Cache-Control: no-cache`, `X-Stream-Id`, `X-Sse-Mode`, `X-Sse-Queue-Capacity`, and `X-Accel-Buffering: no`.

Always bind emitter callbacks so client disconnects stop the session immediately:

```java
emitter.onCompletion(future::end);
emitter.onError(ex -> future.end());
emitter.onTimeout(() -> {
    future.end();
    EmitterOutput.safeComplete(emitter);
});
```

---

## Opt-in AOP Logging (`sse-logging`)

* Uses Spring Boot 4.2.0 `spring-boot-starter-aspectj`.
* Configured centrally by `LoggingAutoConfiguration` + `StreamingLoggingProperties` in `sse-autoconfigure` (disabled by default).
* Enable with `sse.logging.enabled=true`.
* Annotate entry-point methods with `@Streaming(value = "orders-feed", items = true)` to bind metadata via Java 25 `ScopedValue`.
* Intercepts both fluent calls (`streamer.streamSync(mode).stream(req)`, `streamer.streamAsync(mode).stream(req)`) and direct 2-arg calls without double-logging.
* Emits structured logs:

```text
[stream=orders-feed] [thread=http-nio-8080] [stage=ENTER] method=OrderService.streamOrders(..)
[stream=orders-feed id=...] [thread=...] [stage=LIFECYCLE] OPENED
[stream=orders-feed id=...] [thread=sse-producer-...] [stage=PRODUCER] PRODUCED event=1
[stream=orders-feed id=...] [thread=sse-writer-...] [stage=CONSUMER] CONSUMED event=1
[stream=orders-feed id=...] [thread=sse-writer-...] [stage=LIFECYCLE] STOPPED
[stream=orders-feed id=...] [thread=sse-writer-...] [stage=LIFECYCLE] CLOSED outcome=COMPLETED produced=1 consumed=1 pending=0 duration=8ms
[id=...] [mode=streamSync] [delivery=STRICT] [thread=...] [stage=SUMMARY] outcome=COMPLETED produced=1 consumed=1 duration=5ms
[stream=orders-feed] [thread=...] [stage=EXIT] method=OrderService.streamOrders(..) duration=25ms
```

---

## Graceful Shutdown & Core-Level Timeouts

* **`StreamingLifecycleManager`** (Spring `SmartLifecycle`):
  * `start()` calls `engine.open()`.
  * `stop()` calls `engine.shutdown()` (stops admission and invokes `end()` on all active sessions) followed by `engine.awaitTermination(properties.shutdownTimeout())` so active virtual threads drain cleanly before the server exits.
* **Core-level `maxDuration`:**
  * Computed directly inside `StreamingSession.write()` with overflow-safe `toNanosSaturated(Duration)`.
  * Clamps writer waits (`awaitWriter` and `channel.poll`) to `Math.min(heartbeatInterval, remainingDuration)` — zero extra threads, zero scheduled timers.
* **Core-level `maxPauseDuration`:**
  * Tracked inside `SessionStateMachine` under the state lock; expired paused sessions auto-stop, invoke `onCancel`, release permits, and detach `StreamingFuture`.

---

## Example Application

See the standalone companion repository for an end-to-end Spring Boot demo covering sync/async endpoints, `STRICT` vs `BUFFERED` streaming, live `pause()` / `resume()` / `end()` controls, and client consumption:

> **[server-side-events-example](https://github.com/pranit-bhangale/wikimedia-streaming)**
