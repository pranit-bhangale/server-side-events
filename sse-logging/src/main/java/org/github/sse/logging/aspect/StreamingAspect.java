package org.github.sse.logging.aspect;

import org.aspectj.lang.ProceedingJoinPoint;
import org.aspectj.lang.annotation.Around;
import org.aspectj.lang.annotation.Aspect;
import org.aspectj.lang.annotation.Pointcut;
import org.github.sse.core.api.Delivery;
import org.github.sse.core.api.Outcome;
import org.github.sse.core.api.StreamingFuture;
import org.github.sse.core.api.Streamer;
import org.github.sse.core.api.StreamRequest;
import org.github.sse.core.api.StreamResult;
import org.github.sse.core.engine.StreamListener;
import org.github.sse.core.engine.CompositeStreamListener;
import org.github.sse.logging.annotation.Streaming;
import org.jspecify.annotations.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Objects;

/**
 * Spring Boot 4.2.0 AspectJ aspect logging fluent {@link Streamer} calls
 * ({@code streamSync(mode).stream(req)}, {@code streamAsync(mode).stream(req)})
 * and methods annotated with {@link Streaming}.
 *
 * <p>Activated only when {@code sse.logging.enabled=true}. Uses {@link CompositeStreamListener}
 * and Java 25 {@link ScopedValue} metadata without polluting {@code sse-core}.
 */
@Aspect
public class StreamingAspect {

    private final boolean itemsEnabled;
    private final boolean logErrors;
    private final Logger log;

    public StreamingAspect(boolean itemsEnabled, boolean logErrors, String loggerName) {
        Objects.requireNonNull(loggerName, "loggerName must not be null");
        if (loggerName.isBlank()) {
            throw new IllegalArgumentException("loggerName must not be blank");
        }
        this.itemsEnabled = itemsEnabled;
        this.logErrors = logErrors;
        this.log = LoggerFactory.getLogger(loggerName);
    }

    @Pointcut("execution(org.github.sse.core.api.Streamer.SyncStreamStage org.github.sse.core.api.Streamer.streamSync(org.github.sse.core.api.Delivery))")
    public void syncStageSelection() {
    }

    @Pointcut("execution(org.github.sse.core.api.Streamer.AsyncStreamStage org.github.sse.core.api.Streamer.streamAsync(org.github.sse.core.api.Delivery))")
    public void asyncStageSelection() {
    }

    @Pointcut("execution(* org.github.sse.core.api.Streamer.streamSync(org.github.sse.core.api.Delivery, org.github.sse.core.api.StreamRequest))")
    public void directSyncExecution() {
    }

    @Pointcut("execution(* org.github.sse.core.api.Streamer.streamAsync(org.github.sse.core.api.Delivery, org.github.sse.core.api.StreamRequest))")
    public void directAsyncExecution() {
    }

    @Pointcut("@annotation(streaming)")
    public void streamLogAnnotated(Streaming streaming) {
    }

    /**
     * Binds {@link Streaming} metadata via {@link ScopedValue} for nested SSE stream calls.
     */
    @Around("streamLogAnnotated(streaming)")
    public @Nullable Object aroundStreamLogMethod(ProceedingJoinPoint joinPoint, Streaming streaming) throws Throwable {
        var metadata = StreamingContext.Metadata.builder(streaming.value())
                .items(streaming.items() || itemsEnabled)
                .build();
        String signature = joinPoint.getSignature().toShortString();
        long startNanos = System.nanoTime();
        log.info("[stream={}] [thread={}] [stage=ENTER] method={}",
                metadata.name(), threadName(), signature);
        try {
            Object result = ScopedValue.where(StreamingContext.CURRENT, metadata)
                    .call(() -> {
                        try {
                            return joinPoint.proceed();
                        } catch (Throwable ex) {
                            throw new WrappedThrowable(ex);
                        }
                    });
            long elapsedMillis = (System.nanoTime() - startNanos) / 1_000_000;
            log.info("[stream={}] [thread={}] [stage=EXIT] method={} duration={}ms",
                    metadata.name(), threadName(), signature, elapsedMillis);
            return result;
        } catch (WrappedThrowable wrapped) {
            Throwable cause = wrapped.getCause() != null ? wrapped.getCause() : wrapped;
            if (logErrors) {
                long elapsedMillis = (System.nanoTime() - startNanos) / 1_000_000;
                log.warn("[stream={}] [thread={}] [stage=ERROR] method={} duration={}ms error={}",
                        metadata.name(), threadName(), signature, elapsedMillis, cause.toString());
            }
            throw cause;
        }
    }

    /**
     * Decorates the returned {@link Streamer.SyncStreamStage} with structured lifecycle logging.
     */
    @Around("syncStageSelection()")
    public Streamer.SyncStreamStage aroundSyncStage(ProceedingJoinPoint joinPoint) throws Throwable {
        Delivery delivery = (Delivery) joinPoint.getArgs()[0];
        Streamer.SyncStreamStage delegate = (Streamer.SyncStreamStage) joinPoint.proceed();
        StreamingContext.Metadata captured = StreamingContext.current();
        return new Streamer.SyncStreamStage() {
            @Override
            public <T, E> StreamResult stream(StreamRequest<T, E> request) {
                StreamRequest<T, E> instrumented = instrument(request, "streamSync", delivery, captured);
                long startNanos = System.nanoTime();
                try {
                    StreamResult result = delegate.stream(instrumented);
                    log.info("[id={}] [mode=streamSync] [delivery={}] [thread={}] [stage=SUMMARY] outcome={} produced={} consumed={} duration={}ms",
                            instrumented.streamId(), delivery, threadName(),
                            result.outcome(), result.produced(), result.consumed(), result.duration().toMillis());
                    return result;
                } catch (Throwable ex) {
                    logError(instrumented.streamId(), "streamSync", delivery, startNanos, ex);
                    throw ex;
                }
            }
        };
    }

    /**
     * Decorates the returned {@link Streamer.AsyncStreamStage} with structured lifecycle logging.
     */
    @Around("asyncStageSelection()")
    public Streamer.AsyncStreamStage aroundAsyncStage(ProceedingJoinPoint joinPoint) throws Throwable {
        Delivery delivery = (Delivery) joinPoint.getArgs()[0];
        Streamer.AsyncStreamStage delegate = (Streamer.AsyncStreamStage) joinPoint.proceed();
        StreamingContext.Metadata captured = StreamingContext.current();
        return new Streamer.AsyncStreamStage() {
            @Override
            public <T, E> StreamingFuture stream(StreamRequest<T, E> request) {
                StreamRequest<T, E> instrumented = instrument(request, "streamAsync", delivery, captured);
                long startNanos = System.nanoTime();
                try {
                    return delegate.stream(instrumented);
                } catch (Throwable ex) {
                    logError(instrumented.streamId(), "streamAsync", delivery, startNanos, ex);
                    throw ex;
                }
            }
        };
    }

    /**
     * Intercepts direct 2-arg {@code streamSync(mode, request)} / {@code streamAsync(mode, request)} calls.
     */
    @Around("directSyncExecution() || directAsyncExecution()")
    public @Nullable Object aroundDirectExecution(ProceedingJoinPoint joinPoint) throws Throwable {
        Object[] args = joinPoint.getArgs();
        if (args.length == 2 && args[0] instanceof Delivery delivery && args[1] instanceof StreamRequest<?, ?> request) {
            String mode = joinPoint.getSignature().getName();
            StreamRequest<?, ?> instrumented = instrument(request, mode, delivery, StreamingContext.current());
            long startNanos = System.nanoTime();
            try {
                Object result = joinPoint.proceed(new Object[]{delivery, instrumented});
                if (result instanceof StreamResult streamResult) {
                    log.info("[id={}] [mode={}] [delivery={}] [thread={}] [stage=SUMMARY] outcome={} produced={} consumed={} duration={}ms",
                            instrumented.streamId(), mode, delivery, threadName(),
                            streamResult.outcome(), streamResult.produced(), streamResult.consumed(), streamResult.duration().toMillis());
                }
                return result;
            } catch (Throwable ex) {
                logError(instrumented.streamId(), mode, delivery, startNanos, ex);
                throw ex;
            }
        }
        return joinPoint.proceed();
    }

    private void logError(String streamId, String mode, Delivery delivery, long startNanos, Throwable ex) {
        if (logErrors) {
            long elapsedMillis = (System.nanoTime() - startNanos) / 1_000_000;
            log.warn("[id={}] [mode={}] [delivery={}] [thread={}] [stage=ERROR] duration={}ms error={}",
                    streamId, mode, delivery, threadName(), elapsedMillis, ex.toString());
        }
    }

    private <T, E> StreamRequest<T, E> instrument(
            StreamRequest<T, E> request,
            String mode,
            Delivery delivery,
            StreamingContext.@Nullable Metadata metadata
    ) {
        String name = (metadata != null) ? metadata.name() : mode;
        boolean items = (metadata != null) ? metadata.items() : itemsEnabled;
        StreamListener loggingListener = new Slf4jStreamListener(
                log, request.streamId(), name, delivery.name(), items
        );
        StreamListener combined = CompositeStreamListener.of(loggingListener, request.listener());
        return request.toBuilder().listener(combined).build();
    }

    private static String threadName() {
        return Thread.currentThread().getName();
    }

    private static final class WrappedThrowable extends RuntimeException {
        private WrappedThrowable(Throwable cause) {
            super(null, cause, false, false);
        }
    }

    private static final class Slf4jStreamListener implements StreamListener {

        private final Logger log;
        private final String id;
        private final String name;
        private final String delivery;
        private final boolean items;
        private final long startNanos = System.nanoTime();

        private Slf4jStreamListener(
                Logger log,
                String id,
                String name,
                String delivery,
                boolean items
        ) {
            this.log = log;
            this.id = id;
            this.name = name;
            this.delivery = delivery;
            this.items = items;
        }

        @Override
        public void opened() {
            log.info("[{}] [thread={}] [stage=LIFECYCLE] OPENED", context(), threadName());
        }

        @Override
        public void produced(long seq) {
            if (items) {
                log.info("[{}] [thread={}] [stage=PRODUCER] PRODUCED event={}", context(), threadName(), seq);
            }
        }

        @Override
        public void consumed(long seq) {
            if (items) {
                log.info("[{}] [thread={}] [stage=CONSUMER] CONSUMED event={}", context(), threadName(), seq);
            }
        }

        @Override
        public void paused() {
            log.info("[{}] [thread={}] [stage=LIFECYCLE] PAUSED", context(), threadName());
        }

        @Override
        public void resumed() {
            log.info("[{}] [thread={}] [stage=LIFECYCLE] RESUMED", context(), threadName());
        }

        @Override
        public void stopped() {
            log.info("[{}] [thread={}] [stage=LIFECYCLE] STOPPED", context(), threadName());
        }

        @Override
        public void closed(Outcome outcome, long produced, long consumed) {
            long elapsedMillis = (System.nanoTime() - startNanos) / 1_000_000;
            if (outcome == Outcome.FAILED) {
                log.warn("[{}] [thread={}] [stage=LIFECYCLE] CLOSED outcome={} produced={} consumed={} pending={} duration={}ms",
                        context(), threadName(), outcome, produced, consumed, produced - consumed, elapsedMillis);
            } else {
                log.info("[{}] [thread={}] [stage=LIFECYCLE] CLOSED outcome={} produced={} consumed={} pending={} duration={}ms",
                        context(), threadName(), outcome, produced, consumed, produced - consumed, elapsedMillis);
            }
        }

        private String context() {
            return "stream=" + name + " id=" + id + " delivery=" + delivery;
        }
    }
}
