package org.github.sse.core.engine;

import org.github.sse.core.api.Outcome;

import java.util.ArrayList;
import java.util.List;
import java.util.Objects;

/**
 * Composite {@link StreamListener} fanning out lifecycle events to multiple listeners safely.
 */
public final class CompositeStreamListener implements StreamListener {

    private final List<StreamListener> listeners;

    private CompositeStreamListener(List<StreamListener> listeners) {
        this.listeners = listeners;
    }

    /**
     * Composes the provided listeners, skipping {@link StreamListener#NONE}.
     */
    public static StreamListener of(StreamListener... candidates) {
        Objects.requireNonNull(candidates, "candidates must not be null");
        List<StreamListener> active = new ArrayList<>(candidates.length);
        for (StreamListener listener : candidates) {
            Objects.requireNonNull(listener, "listener must not be null");
            if (listener != StreamListener.NONE) {
                active.add(listener);
            }
        }
        if (active.isEmpty()) {
            return StreamListener.NONE;
        }
        if (active.size() == 1) {
            return active.getFirst();
        }
        return new CompositeStreamListener(List.copyOf(active));
    }

    @Override
    public void opened() {
        for (StreamListener listener : listeners) {
            listener.opened();
        }
    }

    @Override
    public void produced(long seq) {
        for (StreamListener listener : listeners) {
            listener.produced(seq);
        }
    }

    @Override
    public void consumed(long seq) {
        for (StreamListener listener : listeners) {
            listener.consumed(seq);
        }
    }

    @Override
    public void paused() {
        for (StreamListener listener : listeners) {
            listener.paused();
        }
    }

    @Override
    public void resumed() {
        for (StreamListener listener : listeners) {
            listener.resumed();
        }
    }

    @Override
    public void stopped() {
        for (StreamListener listener : listeners) {
            listener.stopped();
        }
    }

    @Override
    public void closed(Outcome outcome, long produced, long consumed) {
        for (StreamListener listener : listeners) {
            listener.closed(outcome, produced, consumed);
        }
    }
}
