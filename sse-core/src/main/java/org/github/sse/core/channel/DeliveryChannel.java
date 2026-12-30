package org.github.sse.core.channel;

import org.jspecify.annotations.Nullable;

import java.time.Duration;

/**
 * Single-lock, type-safe backpressure handoff strategy between producer and writer virtual threads.
 *
 * @param <E> encoded event type
 */
public interface DeliveryChannel<E> {

    /** Maximum number of unacknowledged items allowed in flight. */
    int capacity();

    /**
     * Blocks until the producer has credit to read the next upstream item.
     *
     * @return {@code true} if credit was granted, {@code false} if the channel is stopped
     */
    boolean awaitCredit() throws InterruptedException;

    /**
     * Enqueues a produced item or terminal signal.
     *
     * @return {@code true} if accepted, {@code false} if the channel is stopped
     */
    boolean publish(StreamItem<E> item) throws InterruptedException;

    /**
     * Polls the next item, waiting up to {@code timeout}.
     *
     * @return the next item, {@link StreamItem.Stop} if stopped, or {@code null} on timeout
     */
    @Nullable StreamItem<E> poll(Duration timeout) throws InterruptedException;

    /**
     * Releases one credit after the writer has finished delivering a {@link StreamItem.Data} item.
     */
    void ack();

    /**
     * Wakes a writer thread currently waiting in {@link #poll(Duration)} without stopping the channel.
     */
    void wakeup();

    /**
     * Atomically stops the channel, clears buffered items, and wakes all waiting threads.
     */
    void stop();
}
