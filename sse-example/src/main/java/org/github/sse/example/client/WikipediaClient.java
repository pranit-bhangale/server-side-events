package org.github.sse.example.client;

import io.spring.streamsource.AbstractSource;
import io.spring.streamsource.Source;
import org.github.sse.example.model.WikipediaEdit;
import org.jspecify.annotations.Nullable;
import org.springframework.http.MediaType;
import org.springframework.stereotype.Component;
import org.springframework.web.client.RestClient;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.nio.charset.StandardCharsets;
import java.util.Objects;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Optimized streaming client for Wikimedia's live {@code /recentchange} feed.
 *
 * <p>Improvements over a naive inline implementation:
 * <ul>
 *     <li>Injects a dedicated, interruptible {@link RestClient} bean instead of constructing an
 *     {@link java.net.http.HttpClient} per instance.</li>
 *     <li>Accepts an {@link AtomicReference} slot so the SDK's {@code onCancel} hook can close
 *     the raw {@link InputStream} immediately—even if the producer thread is blocked in
 *     {@link BufferedReader#readLine()}.</li>
 *     <li>Handles both raw NDJSON lines and SSE {@code data:} framed lines cleanly.</li>
 *     <li>Constructs immutable {@link WikipediaEdit} records via {@link WikipediaEdit#builder()}.</li>
 * </ul>
 */
@Component
public class WikipediaClient {

    private static final String SSE_DATA_PREFIX = "data:";

    private final RestClient client;
    private final JsonMapper jsonMapper;

    public WikipediaClient(RestClient wikipediaRestClient, JsonMapper jsonMapper) {
        this.client = Objects.requireNonNull(wikipediaRestClient, "wikipediaRestClient must not be null");
        this.jsonMapper = Objects.requireNonNull(jsonMapper, "jsonMapper must not be null");
    }

    /**
     * Opens a live {@link Source} of filtered {@link WikipediaEdit} events for the given wiki.
     *
     * <p>Invoked exclusively on the SSE engine's producer virtual thread.
     *
     * @param wiki      target wiki identifier (for example {@code enwiki} or {@code wikidatawiki})
     * @param streamRef cancellation handle populated with the open {@link InputStream}
     * @return closeable {@link Source} emitting matching {@code edit} and {@code new} events
     */
    public Source<WikipediaEdit> edits(String wiki, AtomicReference<@Nullable InputStream> streamRef) {
        Objects.requireNonNull(wiki, "wiki must not be null");
        Objects.requireNonNull(streamRef, "streamRef must not be null");

        InputStream body = client.get()
                .uri("/recentchange")
                .accept(MediaType.APPLICATION_JSON, MediaType.TEXT_EVENT_STREAM)
                .retrieve()
                .body(InputStream.class);
        if (body == null) {
            throw new IllegalStateException("Wikimedia returned an empty streaming response");
        }
        streamRef.set(body);

        var reader = new BufferedReader(new InputStreamReader(body, StandardCharsets.UTF_8));
        return new AbstractSource<>() {

            @Override
            protected @Nullable WikipediaEdit receiveItem() throws IOException {
                String line;
                while ((line = reader.readLine()) != null) {
                    String payload = extractJsonPayload(line);
                    if (payload == null) {
                        continue;
                    }
                    JsonNode node = jsonMapper.readTree(payload);
                    if (matches(node, wiki)) {
                        return WikipediaEdit.from(node);
                    }
                }
                return null;
            }

            @Override
            protected void handleClose(@Nullable Throwable failure) throws IOException {
                streamRef.compareAndSet(body, null);
                reader.close();
            }
        };
    }

    /**
     * Closes the currently open upstream {@link InputStream}, if any. Safe to call from any thread.
     */
    public static void closeQuietly(AtomicReference<@Nullable InputStream> streamRef) {
        InputStream stream = streamRef.getAndSet(null);
        if (stream != null) {
            try {
                stream.close();
            } catch (IOException ignored) {
                // Closing an already aborted stream is expected during cancellation.
            }
        }
    }

    private static @Nullable String extractJsonPayload(String line) {
        if (line.isBlank() || line.startsWith(":")) {
            return null;
        }
        String trimmed = line.trim();
        if (trimmed.startsWith(SSE_DATA_PREFIX)) {
            trimmed = trimmed.substring(SSE_DATA_PREFIX.length()).trim();
        }
        return trimmed.startsWith("{") ? trimmed : null;
    }

    private static boolean matches(JsonNode node, String wiki) {
        String eventWiki = node.path("wiki").asString("");
        if (!wiki.equals(eventWiki)) {
            return false;
        }
        String type = node.path("type").asString("");
        if (!"edit".equals(type) && !"new".equals(type)) {
            return false;
        }
        String domain = node.path("meta").path("domain").asString("");
        return !"canary".equals(domain);
    }
}
