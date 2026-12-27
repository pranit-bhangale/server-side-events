package org.github.sse.example;

import org.github.sse.autoconfigure.config.SseProperties;
import org.github.sse.core.api.SseState;
import org.github.sse.core.api.SseStreamer;
import org.github.sse.example.model.StreamControlResponse;
import org.github.sse.example.model.WikipediaEdit;
import org.github.sse.logging.aspect.SseStreamLoggingAspect;
import org.github.sse.logging.properties.SseLoggingProperties;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import tools.jackson.databind.json.JsonMapper;

import static org.assertj.core.api.Assertions.assertThat;

@SpringBootTest
class WikipediaExampleTest {

    @Autowired
    private SseStreamer sseStreamer;

    @Autowired
    private SseProperties sseProperties;

    @Autowired
    private SseLoggingProperties loggingProperties;

    @Autowired
    private SseStreamLoggingAspect loggingAspect;

    @Test
    void contextLoadsWithAllFeaturesEnabled() {
        assertThat(sseStreamer).isNotNull();
        assertThat(sseProperties.enabled()).isTrue();
        assertThat(sseProperties.asyncEnabled()).isTrue();
        assertThat(loggingProperties.enabled()).isTrue();
        assertThat(loggingProperties.items()).isTrue();
        assertThat(loggingAspect).isNotNull();
    }

    @Test
    void parsesWikipediaEditViaBuilder() {
        var mapper = JsonMapper.builder().build();
        var node = mapper.readTree("""
                {
                  "meta": {"id": "evt-123", "domain": "en.wikipedia.org"},
                  "wiki": "enwiki",
                  "type": "edit",
                  "title": "Virtual thread",
                  "user": "Alice",
                  "bot": false,
                  "minor": true,
                  "comment": "Clarify Javadoc",
                  "length": {"old": 100, "new": 142},
                  "title_url": "https://en.wikipedia.org/wiki/Virtual_thread",
                  "timestamp": 1700000000
                }
                """);

        WikipediaEdit edit = WikipediaEdit.from(node);
        assertThat(edit.id()).isEqualTo("evt-123");
        assertThat(edit.title()).isEqualTo("Virtual thread");
        assertThat(edit.bytesDelta()).isEqualTo(42);
        assertThat(edit.minor()).isTrue();
    }

    @Test
    void buildsStreamControlResponseViaBuilder() {
        StreamControlResponse response = StreamControlResponse.builder("stream-1", "pause")
                .success(true)
                .state(SseState.PAUSED)
                .activeStreams(1)
                .build();

        assertThat(response.streamId()).isEqualTo("stream-1");
        assertThat(response.state()).isEqualTo(SseState.PAUSED);
        assertThat(response.success()).isTrue();
    }
}
