package org.github.sse.core.logging;

import org.github.sse.core.api.Delivery;
import org.github.sse.core.api.Outcome;
import org.github.sse.core.engine.StreamListener;

import java.util.Objects;
import java.util.UUID;

/**
 * Framework-free structured lifecycle logger using {@link System.Logger}.
 */
public final class StreamLogger implements StreamListener {

    private static final System.Logger LOG = System.getLogger("sse.stream");

    private final String id;
    private final String name;
    private final Delivery delivery;
    private final boolean items;
    private final long startNanos = System.nanoTime();

    public StreamLogger(String name, Delivery delivery, boolean items) {
        this(UUID.randomUUID().toString().substring(0, 8), name, delivery, items);
    }

    public StreamLogger(String id, String name, Delivery delivery, boolean items) {
        this.id = Objects.requireNonNull(id, "id must not be null");
        this.name = Objects.requireNonNull(name, "name must not be null");
        this.delivery = Objects.requireNonNull(delivery, "delivery must not be null");
        this.items = items;
    }

    @Override
    public void opened() {
        LOG.log(System.Logger.Level.INFO,
                "[{0}] [thread={1}] [stage=LIFECYCLE] OPENED",
                context(), thread());
    }

    @Override
    public void produced(long seq) {
        if (!items) {
            return;
        }
        LOG.log(System.Logger.Level.INFO,
                "[{0}] [thread={1}] [stage=PRODUCER] PRODUCED event={2}",
                context(), thread(), seq);
    }

    @Override
    public void consumed(long seq) {
        if (!items) {
            return;
        }
        LOG.log(System.Logger.Level.INFO,
                "[{0}] [thread={1}] [stage=CONSUMER] CONSUMED event={2}",
                context(), thread(), seq);
    }

    @Override
    public void paused() {
        LOG.log(System.Logger.Level.INFO,
                "[{0}] [thread={1}] [stage=LIFECYCLE] PAUSED",
                context(), thread());
    }

    @Override
    public void resumed() {
        LOG.log(System.Logger.Level.INFO,
                "[{0}] [thread={1}] [stage=LIFECYCLE] RESUMED",
                context(), thread());
    }

    @Override
    public void closed(Outcome outcome, long produced, long consumed) {
        var level = outcome == Outcome.FAILED ? System.Logger.Level.WARNING : System.Logger.Level.INFO;
        long elapsedMillis = (System.nanoTime() - startNanos) / 1_000_000;
        LOG.log(level,
                "[{0}] [thread={1}] [stage=LIFECYCLE] CLOSED outcome={2} produced={3} consumed={4} pending={5} duration={6}ms",
                context(), thread(), outcome, produced, consumed, produced - consumed, elapsedMillis);
    }

    private String context() {
        return "stream=" + name + " id=" + id + " delivery=" + delivery;
    }

    private String thread() {
        return Thread.currentThread().getName();
    }
}
