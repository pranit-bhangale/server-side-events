package org.github.sse.core.channel;

import org.jspecify.annotations.Nullable;

import java.time.Duration;
import java.util.Objects;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.ReentrantLock;

/**
 * Strict 1-in-flight lockstep delivery channel with zero prefetch.
 *
 * <p>The producer cannot read item {@code k + 1} until the writer has finished delivering
 * item {@code k} and called {@link #ack()}.
 *
 * @param <E> encoded event type
 */
public final class StrictDeliveryChannel<E> implements DeliveryChannel<E> {

    public static final int CAPACITY = 1;

    private final ReentrantLock lock = new ReentrantLock();
    private final Condition canProduce = lock.newCondition();
    private final Condition canConsume = lock.newCondition();

    private @Nullable StreamItem<E> slot;
    private boolean inFlight;
    private boolean woken;
    private boolean stopped;

    @Override
    public int capacity() {
        return CAPACITY;
    }

    @Override
    public boolean awaitCredit() throws InterruptedException {
        lock.lock();
        try {
            while (!stopped && inFlight) {
                canProduce.await();
            }
            if (stopped) {
                return false;
            }
            inFlight = true;
            return true;
        } finally {
            lock.unlock();
        }
    }

    @Override
    public boolean publish(StreamItem<E> item) throws InterruptedException {
        Objects.requireNonNull(item, "item must not be null");
        lock.lock();
        try {
            boolean isData = item instanceof StreamItem.Data<E>;
            while (!stopped && isData && slot != null) {
                canProduce.await();
            }
            if (stopped) {
                return false;
            }
            slot = item;
            canConsume.signal();
            return true;
        } finally {
            lock.unlock();
        }
    }

    @Override
    public @Nullable StreamItem<E> poll(Duration timeout) throws InterruptedException {
        Objects.requireNonNull(timeout, "timeout must not be null");
        long remainingNanos = timeout.toNanos();
        lock.lock();
        try {
            while (!stopped && !woken && slot == null) {
                if (remainingNanos <= 0) {
                    return null;
                }
                remainingNanos = canConsume.awaitNanos(remainingNanos);
            }
            if (stopped) {
                return new StreamItem.Stop<>();
            }
            if (slot == null) {
                woken = false;
                return null;
            }
            woken = false;
            StreamItem<E> item = slot;
            slot = null;
            if (!(item instanceof StreamItem.Data<E>)) {
                inFlight = false;
                canProduce.signal();
            }
            return item;
        } finally {
            lock.unlock();
        }
    }

    @Override
    public void ack() {
        lock.lock();
        try {
            inFlight = false;
            canProduce.signal();
        } finally {
            lock.unlock();
        }
    }

    @Override
    public void wakeup() {
        lock.lock();
        try {
            woken = true;
            canConsume.signalAll();
        } finally {
            lock.unlock();
        }
    }

    @Override
    public void stop() {
        lock.lock();
        try {
            if (stopped) {
                return;
            }
            stopped = true;
            woken = false;
            slot = null;
            inFlight = false;
            canProduce.signalAll();
            canConsume.signalAll();
        } finally {
            lock.unlock();
        }
    }
}
