package com.screenly.booking.config;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.http.client.SimpleClientHttpRequestFactory;
import org.springframework.web.client.RestClient;

import java.time.Duration;

@Configuration
public class RestClientConfig {

    @Bean
    public RestClient catalogRestClient(
            RestClient.Builder builder,
            @Value("${screenly.catalog.base-url}") String baseUrl,
            @Value("${screenly.http.connect-timeout-ms:2000}") int connectTimeoutMs,
            @Value("${screenly.http.read-timeout-ms:4000}") int readTimeoutMs
    ) {
        return builder.clone()
                .baseUrl(baseUrl)
                .requestFactory(requestFactory(connectTimeoutMs, readTimeoutMs))
                .build();
    }

    @Bean
    public RestClient inventoryRestClient(
            RestClient.Builder builder,
            @Value("${screenly.inventory.base-url}") String baseUrl,
            @Value("${screenly.http.connect-timeout-ms:2000}") int connectTimeoutMs,
            @Value("${screenly.http.read-timeout-ms:4000}") int readTimeoutMs
    ) {
        return builder.clone()
                .baseUrl(baseUrl)
                .requestFactory(requestFactory(connectTimeoutMs, readTimeoutMs))
                .build();
    }

    @Bean
    public RestClient paymentRestClient(
            RestClient.Builder builder,
            @Value("${screenly.payment.base-url:http://localhost:8085}") String baseUrl,
            @Value("${screenly.http.connect-timeout-ms:2000}") int connectTimeoutMs,
            @Value("${screenly.http.read-timeout-ms:4000}") int readTimeoutMs
    ) {
        return builder.clone()
                .baseUrl(baseUrl)
                .requestFactory(requestFactory(connectTimeoutMs, readTimeoutMs))
                .build();
    }

    private SimpleClientHttpRequestFactory requestFactory(int connectTimeoutMs, int readTimeoutMs) {
        SimpleClientHttpRequestFactory factory = new SimpleClientHttpRequestFactory();
        factory.setConnectTimeout(Duration.ofMillis(connectTimeoutMs));
        factory.setReadTimeout(Duration.ofMillis(readTimeoutMs));
        return factory;
    }
}
