package org.github.sse.example.config;

import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.http.client.JdkClientHttpRequestFactory;
import org.springframework.web.client.RestClient;

import java.net.http.HttpClient;
import java.time.Duration;

/**
 * Configures an interruptible JDK {@link RestClient} dedicated to long-lived Wikimedia streaming.
 *
 * <p>No read timeout is applied because EventStreams responses are intentionally open-ended;
 * cancellation closes the underlying {@link java.io.InputStream} directly.
 */
@Configuration
public class WikipediaClientConfig {

    @Bean
    public RestClient wikipediaRestClient(RestClient.Builder builder) {
        HttpClient httpClient = HttpClient.newBuilder()
                .connectTimeout(Duration.ofSeconds(10))
                .build();
        return builder
                .requestFactory(new JdkClientHttpRequestFactory(httpClient))
                .baseUrl("https://stream.wikimedia.org/v2/stream")
                .defaultHeader("User-Agent", "sse-sdk-wikipedia-example/0.1 (virtual-thread-demo)")
                .build();
    }
}
