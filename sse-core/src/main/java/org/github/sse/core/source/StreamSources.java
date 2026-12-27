package org.github.sse.core.source;

import io.spring.streamsource.AbstractSource;
import io.spring.streamsource.Source;
import org.jspecify.annotations.Nullable;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.nio.charset.StandardCharsets;
import java.util.Iterator;
import java.util.Objects;
import java.util.stream.Stream;

/**
 * Factory adapters producing {@link Source} instances from common Java I/O and stream types.
 */
public final class StreamSources {

    private StreamSources() {
    }

    /**
     * Reads UTF-8 lines directly via {@link BufferedReader#readLine()} so {@link IOException}
     * propagates cleanly without {@code UncheckedIOException} wrapping.
     */
    public static Source<String> lines(InputStream in) {
        Objects.requireNonNull(in, "InputStream must not be null");
        var reader = new BufferedReader(new InputStreamReader(in, StandardCharsets.UTF_8));
        return new AbstractSource<>() {

            @Override
            protected @Nullable String receiveItem() throws IOException {
                return reader.readLine();
            }

            @Override
            protected void handleClose(@Nullable Throwable failure) throws IOException {
                reader.close();
            }
        };
    }

    /**
     * Wraps a Java {@link Stream} and closes it when the SSE session ends.
     * Elements must be non-null.
     */
    public static <T> Source<T> of(Stream<T> stream) {
        Objects.requireNonNull(stream, "Stream must not be null");
        Iterator<T> it = stream.iterator();
        return new AbstractSource<>() {

            @Override
            protected @Nullable T receiveItem() {
                if (!it.hasNext()) {
                    return null;
                }
                return Objects.requireNonNull(it.next(), "Stream element must not be null");
            }

            @Override
            protected void handleClose(@Nullable Throwable failure) {
                stream.close();
            }
        };
    }

    /**
     * Wraps an {@link Iterator} of non-null elements.
     */
    public static <T> Source<T> of(Iterator<T> iterator) {
        Objects.requireNonNull(iterator, "Iterator must not be null");
        return new AbstractSource<>() {

            @Override
            protected @Nullable T receiveItem() {
                if (!iterator.hasNext()) {
                    return null;
                }
                return Objects.requireNonNull(iterator.next(), "Iterator element must not be null");
            }

            @Override
            protected void handleClose(@Nullable Throwable failure) {
                // Nothing to close for a plain Iterator.
            }
        };
    }
}
