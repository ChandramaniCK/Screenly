package com.screenly.gateway.filter;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import com.screenly.common.security.SecurityHeaders;
import com.screenly.gateway.config.JwtProperties;
import io.jsonwebtoken.Jwts;
import io.jsonwebtoken.security.Keys;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.cloud.gateway.filter.GatewayFilterChain;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpStatus;
import org.springframework.mock.http.server.reactive.MockServerHttpRequest;
import org.springframework.mock.web.server.MockServerWebExchange;
import org.springframework.web.server.ServerWebExchange;
import reactor.core.publisher.Mono;

import javax.crypto.SecretKey;
import java.nio.charset.StandardCharsets;
import java.util.Date;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;

class JwtAuthenticationFilterTest {

    private static final String SECRET = "screenly-super-secret-dev-jwt-key-change-in-production-2026";

    private JwtAuthenticationFilter jwtFilter;
    private CorrelationIdFilter correlationIdFilter;
    private SecretKey signingKey;

    @BeforeEach
    void setUp() {
        ObjectMapper mapper = new ObjectMapper().registerModule(new JavaTimeModule());
        jwtFilter = new JwtAuthenticationFilter(new JwtProperties(SECRET), mapper);
        correlationIdFilter = new CorrelationIdFilter();
        signingKey = Keys.hmacShaKeyFor(SECRET.getBytes(StandardCharsets.UTF_8));
    }

    @Test
    void publicEndpointShouldPassAndStripSpoofedIdentityHeaders() {
        MockServerHttpRequest request = MockServerHttpRequest.post("/api/auth/login")
                .header(SecurityHeaders.HEADER_USER_ID, "spoofed-id")
                .header(SecurityHeaders.HEADER_USER_ROLE, "ADMIN")
                .build();
        MockServerWebExchange exchange = MockServerWebExchange.from(request);

        AtomicReference<ServerWebExchange> forwarded = new AtomicReference<>();
        GatewayFilterChain chain = ex -> {
            forwarded.set(ex);
            return Mono.empty();
        };

        jwtFilter.filter(exchange, chain).block();

        assertThat(forwarded.get()).isNotNull();
        assertThat(forwarded.get().getRequest().getHeaders().containsKey(SecurityHeaders.HEADER_USER_ID)).isFalse();
        assertThat(forwarded.get().getRequest().getHeaders().containsKey(SecurityHeaders.HEADER_USER_ROLE)).isFalse();
    }

    @Test
    void protectedEndpointWithoutTokenShouldReturn401() {
        MockServerHttpRequest request = MockServerHttpRequest.get("/api/bookings").build();
        MockServerWebExchange exchange = MockServerWebExchange.from(request);

        jwtFilter.filter(exchange, ex -> Mono.empty()).block();

        assertThat(exchange.getResponse().getStatusCode()).isEqualTo(HttpStatus.UNAUTHORIZED);
    }

    @Test
    void protectedEndpointWithValidUserTokenShouldPropagateHeaders() {
        String userId = UUID.randomUUID().toString();
        String token = createToken(userId, "user@screenly.dev", "USER");

        MockServerHttpRequest request = MockServerHttpRequest.get("/api/bookings")
                .header(HttpHeaders.AUTHORIZATION, "Bearer " + token)
                .build();
        MockServerWebExchange exchange = MockServerWebExchange.from(request);

        AtomicReference<ServerWebExchange> forwarded = new AtomicReference<>();
        jwtFilter.filter(exchange, ex -> {
            forwarded.set(ex);
            return Mono.empty();
        }).block();

        assertThat(forwarded.get()).isNotNull();
        assertThat(forwarded.get().getRequest().getHeaders().getFirst(SecurityHeaders.HEADER_USER_ID)).isEqualTo(userId);
        assertThat(forwarded.get().getRequest().getHeaders().getFirst(SecurityHeaders.HEADER_USER_EMAIL)).isEqualTo("user@screenly.dev");
        assertThat(forwarded.get().getRequest().getHeaders().getFirst(SecurityHeaders.HEADER_USER_ROLE)).isEqualTo("USER");
    }

    @Test
    void adminEndpointShouldRejectNonAdminWith403AndAllowAdmin() {
        String userToken = createToken(UUID.randomUUID().toString(), "user@screenly.dev", "USER");
        MockServerWebExchange userExchange = MockServerWebExchange.from(
                MockServerHttpRequest.post("/api/admin/catalog/events")
                        .header(HttpHeaders.AUTHORIZATION, "Bearer " + userToken)
                        .build()
        );
        jwtFilter.filter(userExchange, ex -> Mono.empty()).block();
        assertThat(userExchange.getResponse().getStatusCode()).isEqualTo(HttpStatus.FORBIDDEN);

        String adminToken = createToken(UUID.randomUUID().toString(), "admin@screenly.dev", "ADMIN");
        MockServerWebExchange adminExchange = MockServerWebExchange.from(
                MockServerHttpRequest.post("/api/admin/catalog/events")
                        .header(HttpHeaders.AUTHORIZATION, "Bearer " + adminToken)
                        .build()
        );
        AtomicReference<ServerWebExchange> forwarded = new AtomicReference<>();
        jwtFilter.filter(adminExchange, ex -> {
            forwarded.set(ex);
            return Mono.empty();
        }).block();
        assertThat(forwarded.get()).isNotNull();
        assertThat(forwarded.get().getRequest().getHeaders().getFirst(SecurityHeaders.HEADER_USER_ROLE)).isEqualTo("ADMIN");
    }

    @Test
    void correlationIdFilterShouldGenerateHeaderWhenMissing() {
        MockServerWebExchange exchange = MockServerWebExchange.from(MockServerHttpRequest.get("/api/catalog/events").build());
        AtomicReference<ServerWebExchange> forwarded = new AtomicReference<>();

        correlationIdFilter.filter(exchange, ex -> {
            forwarded.set(ex);
            return Mono.empty();
        }).block();

        String requestCorrId = forwarded.get().getRequest().getHeaders().getFirst(SecurityHeaders.HEADER_CORRELATION_ID);
        String responseCorrId = exchange.getResponse().getHeaders().getFirst(SecurityHeaders.HEADER_CORRELATION_ID);
        assertThat(requestCorrId).isNotBlank();
        assertThat(responseCorrId).isEqualTo(requestCorrId);
    }

    private String createToken(String userId, String email, String role) {
        Date now = new Date();
        return Jwts.builder()
                .subject(email)
                .claim("userId", userId)
                .claim("role", role)
                .issuedAt(now)
                .expiration(new Date(now.getTime() + 60000))
                .signWith(signingKey)
                .compact();
    }
}
