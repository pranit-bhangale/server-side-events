package org.github.sse.logging.aspect;

import org.aspectj.lang.ProceedingJoinPoint;
import org.aspectj.lang.annotation.Around;
import org.aspectj.lang.annotation.Aspect;
import org.aspectj.lang.annotation.Pointcut;
import org.github.sse.core.api.Outcome;
import org.github.sse.core.api.StreamRequest;
import org.github.sse.core.api.StreamResult;
import org.github.sse.core.engine.StreamListener;
import org.github.sse.logging.properties.SseLoggingProperties;
import org.github.sse.logging.annotation.StreamLog;
import org.jspecify.annotations.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Objects;

/**
 * AspectJ aspect that logs {@link org.github.sse.core.api.SseStreamer} calls and methods
 * annotated with {@link StreamLog}.
 *
 * <p>Activated only when {@code sse.logging.enabled=true}.
 */
@Aspect
public class SseStreamLoggingAspect {

    private final SseLoggingProperties properties;
    private final Logger log;

    public SseStreamLoggingAspect(SseLoggingProperties properties) {
        this.properties = Objects.requireNonNull(properties, "properties must not be null");
        this.log = LoggerFactory.getLogger(properties.loggerName());
    }

    @Pointcut("execution(* org.github.sse.core.api.SseStreamer.streamSync(..))")
    public void streamSyncExecution() {
    }

    @Pointcut("execution(* org.github.sse.core.api.SseStreamer.streamAsync(..))")
    public void streamAsyncExecution() {
    }

    @Pointcut("@annotation(streamLog)")
    public void streamLogAnnotated(StreamLog streamLog) {
    }

    /**
     * Binds {@link StreamLog} metadata via {@link ScopedValue} for any nested SSE stream call.
     */
    @Around("streamLogAnnotated(streamLog)")
    public @Nullable Object aroundStreamLogMethod(ProceedingJoinPoint joinPoint, StreamLog streamLog) throws Throwable {
        var metadata = StreamLogContext.Metadata.builder(streamLog.value())
                .items(streamLog.items() || properties.items())
                .build();
        String signature = joinPoint.getSignature().toShortString();
        long startNanos = System.nanoTime();
        log.info("[stream={}] [thread={}] [stage=ENTER] method={}",
                metadata.name(), threadName(), signature);
        try {
            Object result = ScopedValue.where(StreamLogContext.CURRENT, metadata)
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
            if (properties.logErrors()) {
                long elapsedMillis = (System.nanoTime() - startNanos) / 1_000_000;
                log.warn("[stream={}] [thread={}] [stage=ERROR] method={} duration={}ms error={}",
                        metadata.name(), threadName(), signature, elapsedMillis, cause.toString());
            }
            throw cause;
        }
    }

    /**
     * Wraps the {@link StreamRequest} listener with structured lifecycle logging for both
     * {@code streamSync} and {@code streamAsync}.
     */
    @Around("streamSyncExecution() || streamAsyncExecution()")
    public @Nullable Object aroundStreamExecution(ProceedingJoinPoint joinPoint) throws Throwable {
        Object[] args = joinPoint.getArgs();
        if (args.length == 1 && args[0] instanceof StreamRequest<?, ?> request) {
            StreamRequest<?, ?> instrumented = instrument(request, joinPoint.getSignature().getName());
            args = new Object[]{instrumented};
            return proceedWithLogging(joinPoint, args, instrumented.streamId(), joinPoint.getSignature().getName());
        }
        return joinPoint.proceed();
    }

    private @Nullable Object proceedWithLogging(
            ProceedingJoinPoint joinPoint,
            Object[] args,
            String streamId,
            String mode
    ) throws Throwable {
        long startNanos = System.nanoTime();
        try {
            Object result = joinPoint.proceed(args);
            if (result instanceof StreamResult streamResult) {
                log.info("[id={}] [mode={}] [thread={}] [stage=SUMMARY] outcome={} produced={} consumed={} duration={}ms",
                        streamId, mode, threadName(), streamResult.outcome(),
                        streamResult.produced(), streamResult.consumed(), streamResult.duration().toMillis());
            }
            return result;
        } catch (Throwable ex) {
            if (properties.logErrors()) {
                long elapsedMillis = (System.nanoTime() - startNanos) / 1_000_000;
                log.warn("[id={}] [mode={}] [thread={}] [stage=ERROR] duration={}ms error={}",
                        streamId, mode, threadName(), elapsedMillis, ex.toString());
            }
            throw ex;
        }
    }

    private <T, E> StreamRequest<T, E> instrument(StreamRequest<T, E> request, String mode) {
        StreamLogContext.Metadata metadata = StreamLogContext.current();
        String name = (metadata != null) ? metadata.name() : mode;
        boolean items = (metadata != null) ? metadata.items() : properties.items();
        StreamListener delegate = request.listener();
        StreamListener loggingListener = new Slf4jStreamListener(
                log, request.streamId(), name, request.delivery().name(), items, delegate
        );
        return StreamRequest.builder(request.opener(), request.mapper(), request.output())
                .streamId(request.streamId())
                .onCancel(request.onCancel())
                .listener(loggingListener)
                .delivery(request.delivery())
                .autoStart(request.autoStart())
                .build();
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
        private final StreamListener delegate;
        private final long startNanos = System.nanoTime();

        private Slf4jStreamListener(
                Logger log,
                String id,
                String name,
                String delivery,
                boolean items,
                StreamListener delegate
        ) {
            this.log = log;
            this.id = id;
            this.name = name;
            this.delivery = delivery;
            this.items = items;
            this.delegate = delegate;
        }

        @Override
        public void opened() {
            log.info("[{}] [thread={}] [stage=LIFECYCLE] OPENED", context(), threadName());
            delegate.opened();
        }

        @Override
        public void produced(long seq) {
            if (items) {
                log.info("[{}] [thread={}] [stage=PRODUCER] PRODUCED event={}", context(), threadName(), seq);
            }
            delegate.produced(seq);
        }

        @Override
        public void consumed(long seq) {
            if (items) {
                log.info("[{}] [thread={}] [stage=CONSUMER] CONSUMED event={}", context(), threadName(), seq);
            }
            delegate.consumed(seq);
        }

        @Override
        public void paused() {
            log.info("[{}] [thread={}] [stage=LIFECYCLE] PAUSED", context(), threadName());
            delegate.paused();
        }

        @Override
        public void resumed() {
            log.info("[{}] [thread={}] [stage=LIFECYCLE] RESUMED", context(), threadName());
            delegate.resumed();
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
            delegate.closed(outcome, produced, consumed);
        }

        private String context() {
            return "stream=" + name + " id=" + id + " delivery=" + delivery;
        }
    }
}
