package org.github.sse.example.model;

import tools.jackson.databind.JsonNode;

import java.time.Instant;
import java.util.Objects;

/**
 * Immutable projection of a single Wikimedia recent-change event.
 *
 * <p>Always construct via {@link #builder()} or {@link #from(JsonNode)}.
 *
 * @param id         Wikimedia event identifier
 * @param wiki       source wiki code (for example {@code enwiki})
 * @param type       change type ({@code edit} or {@code new})
 * @param title      page title
 * @param user       author username or IP
 * @param bot        whether the edit was performed by a bot account
 * @param minor      whether the edit was marked minor
 * @param comment    edit summary comment
 * @param oldLength  previous revision byte length
 * @param newLength  new revision byte length
 * @param titleUrl   canonical URL of the edited page
 * @param timestamp  event timestamp
 */
public record WikipediaEdit(
        String id,
        String wiki,
        String type,
        String title,
        String user,
        boolean bot,
        boolean minor,
        String comment,
        int oldLength,
        int newLength,
        String titleUrl,
        Instant timestamp
) {
    /**
     * Validates non-null invariants on {@link WikipediaEdit}.
     */
    public WikipediaEdit {
        Objects.requireNonNull(id, "id must not be null");
        Objects.requireNonNull(wiki, "wiki must not be null");
        Objects.requireNonNull(type, "type must not be null");
        Objects.requireNonNull(title, "title must not be null");
        Objects.requireNonNull(user, "user must not be null");
        Objects.requireNonNull(comment, "comment must not be null");
        Objects.requireNonNull(titleUrl, "titleUrl must not be null");
        Objects.requireNonNull(timestamp, "timestamp must not be null");
    }

    /**
     * Returns the signed byte-size delta ({@code newLength - oldLength}).
     */
    public int bytesDelta() {
        return newLength - oldLength;
    }

    /**
     * Parses a Wikimedia recent-change JSON node using {@link #builder()}.
     */
    public static WikipediaEdit from(JsonNode node) {
        Objects.requireNonNull(node, "node must not be null");
        long epochSeconds = node.path("timestamp").asLong(0L);
        Instant ts = epochSeconds > 0L ? Instant.ofEpochSecond(epochSeconds) : Instant.now();
        String eventId = node.path("meta").path("id").asString("");
        if (eventId.isBlank()) {
            eventId = String.valueOf(node.path("id").asLong(0L));
        }
        return builder()
                .id(eventId)
                .wiki(node.path("wiki").asString(""))
                .type(node.path("type").asString("edit"))
                .title(node.path("title").asString(""))
                .user(node.path("user").asString("anonymous"))
                .bot(node.path("bot").asBoolean(false))
                .minor(node.path("minor").asBoolean(false))
                .comment(node.path("comment").asString(""))
                .oldLength(node.path("length").path("old").asInt(0))
                .newLength(node.path("length").path("new").asInt(0))
                .titleUrl(node.path("title_url").asString(""))
                .timestamp(ts)
                .build();
    }

    /**
     * Creates a new fluent {@link Builder} for {@link WikipediaEdit}.
     */
    public static Builder builder() {
        return new Builder();
    }

    /**
     * Fluent builder for {@link WikipediaEdit}.
     */
    public static final class Builder {
        private String id = "";
        private String wiki = "enwiki";
        private String type = "edit";
        private String title = "";
        private String user = "anonymous";
        private boolean bot;
        private boolean minor;
        private String comment = "";
        private int oldLength;
        private int newLength;
        private String titleUrl = "";
        private Instant timestamp = Instant.now();

        private Builder() {
        }

        public Builder id(String id) {
            this.id = Objects.requireNonNull(id, "id must not be null");
            return this;
        }

        public Builder wiki(String wiki) {
            this.wiki = Objects.requireNonNull(wiki, "wiki must not be null");
            return this;
        }

        public Builder type(String type) {
            this.type = Objects.requireNonNull(type, "type must not be null");
            return this;
        }

        public Builder title(String title) {
            this.title = Objects.requireNonNull(title, "title must not be null");
            return this;
        }

        public Builder user(String user) {
            this.user = Objects.requireNonNull(user, "user must not be null");
            return this;
        }

        public Builder bot(boolean bot) {
            this.bot = bot;
            return this;
        }

        public Builder minor(boolean minor) {
            this.minor = minor;
            return this;
        }

        public Builder comment(String comment) {
            this.comment = Objects.requireNonNull(comment, "comment must not be null");
            return this;
        }

        public Builder oldLength(int oldLength) {
            this.oldLength = oldLength;
            return this;
        }

        public Builder newLength(int newLength) {
            this.newLength = newLength;
            return this;
        }

        public Builder titleUrl(String titleUrl) {
            this.titleUrl = Objects.requireNonNull(titleUrl, "titleUrl must not be null");
            return this;
        }

        public Builder timestamp(Instant timestamp) {
            this.timestamp = Objects.requireNonNull(timestamp, "timestamp must not be null");
            return this;
        }

        /**
         * Builds and validates a {@link WikipediaEdit} instance.
         */
        public WikipediaEdit build() {
            return new WikipediaEdit(
                    id, wiki, type, title, user, bot, minor,
                    comment, oldLength, newLength, titleUrl, timestamp
            );
        }
    }
}
