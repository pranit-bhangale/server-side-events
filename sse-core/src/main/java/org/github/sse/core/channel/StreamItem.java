package org.github.sse.core.channel;

import java.util.Objects;

/**
 * Type-safe sealed message passed between producer and writer virtual threads.
 *
 * @param <E> encoded event type
 */
public sealed interface StreamItem<E>
        permits StreamItem.Data, StreamItem.Done, StreamItem.Failed, StreamItem.Stop {

    record Data<E>(E event) implements StreamItem<E> {
        public Data {
            Objects.requireNonNull(event, "event must not be null");
        }
    }

    record Done<E>() implements StreamItem<E> {
    }

    record Failed<E>() implements StreamItem<E> {
    }

    record Stop<E>() implements StreamItem<E> {
    }
}
