package com.screenly.gateway.filter;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.screenly.common.dto.ErrorResponse;
import com.screenly.common.security.SecurityHeaders;
import com.screenly.gateway.config.JwtProperties;
import io.jsonwebtoken.Claims;
import io.jsonwebtoken.JwtException;
import io.jsonwebtoken.Jwts;
import io.jsonwebtoken.security.Keys;
import org.springframework.cloud.gateway.filter.GatewayFilterChain;
import org.springframework.cloud.gateway.filter.GlobalFilter;
import org.springframework.core.Ordered;
import org.springframework.core.io.buffer.DataBuffer;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpMethod;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.server.reactive.ServerHttpRequest;
import org.springframework.http.server.reactive.ServerHttpResponse;
import org.springframework.stereotype.Component;
import org.springframework.web.server.ServerWebExchange;
import reactor.core.publisher.Mono;

import javax.crypto.SecretKey;
import java.nio.charset.StandardCharsets;

/**
 * Validates JWT Bearer tokens at the gateway edge, enforces admin route access,
 * strips spoofed identity headers, and forwards verified user claims downstream.
 */
@Component
public class JwtAuthenticationFilter implements GlobalFilter, Ordered {

    private static final String BEARER_PREFIX = "Bearer ";

    private final SecretKey signingKey;
    private final ObjectMapper objectMapper;

    public JwtAuthenticationFilter(JwtProperties jwtProperties, ObjectMapper objectMapper) {
        this.signingKey = Keys.hmacShaKeyFor(jwtProperties.secret().getBytes(StandardCharsets.UTF_8));
        this.objectMapper = objectMapper;
    }

    @Override
    public Mono<Void> filter(ServerWebExchange exchange, GatewayFilterChain chain) {
        ServerHttpRequest request = exchange.getRequest();
        String path = request.getURI().getPath();
        HttpMethod method = request.getMethod();

        // Always strip client-supplied identity headers to prevent spoofing.
        ServerHttpRequest.Builder cleanBuilder = request.mutate()
                .headers(headers -> {
                    headers.remove(SecurityHeaders.HEADER_USER_ID);
                    headers.remove(SecurityHeaders.HEADER_USER_EMAIL);
                    headers.remove(SecurityHeaders.HEADER_USER_ROLE);
                });

        if (isPublicEndpoint(path, method)) {
            return chain.filter(exchange.mutate().request(cleanBuilder.build()).build());
        }

        String authHeader = request.getHeaders().getFirst(HttpHeaders.AUTHORIZATION);
        if (authHeader == null || !authHeader.startsWith(BEARER_PREFIX)) {
            return writeError(exchange, HttpStatus.UNAUTHORIZED, "UNAUTHORIZED", "Missing or invalid Authorization header");
        }

        String token = authHeader.substring(BEARER_PREFIX.length()).trim();
        Claims claims;
        try {
            claims = Jwts.parser()
                    .verifyWith(signingKey)
                    .build()
                    .parseSignedClaims(token)
                    .getPayload();
        } catch (JwtException | IllegalArgumentException ex) {
            return writeError(exchange, HttpStatus.UNAUTHORIZED, "INVALID_TOKEN", "JWT token is invalid or expired");
        }

        String userId = claims.get("userId", String.class);
        String email = claims.getSubject();
        String role = claims.get("role", String.class);

        if (userId == null || userId.isBlank() || email == null || email.isBlank() || role == null || role.isBlank()) {
            return writeError(exchange, HttpStatus.UNAUTHORIZED, "INVALID_TOKEN", "JWT token is missing required claims");
        }

        if (isAdminOnlyEndpoint(path) && !SecurityHeaders.ROLE_ADMIN.equalsIgnoreCase(role)) {
            return writeError(exchange, HttpStatus.FORBIDDEN, "FORBIDDEN", "Administrator role is required");
        }

        ServerHttpRequest authenticatedRequest = cleanBuilder
                .header(SecurityHeaders.HEADER_USER_ID, userId)
                .header(SecurityHeaders.HEADER_USER_EMAIL, email)
                .header(SecurityHeaders.HEADER_USER_ROLE, role.toUpperCase())
                .build();

        return chain.filter(exchange.mutate().request(authenticatedRequest).build());
    }

    private boolean isPublicEndpoint(String path, HttpMethod method) {
        if (HttpMethod.OPTIONS.equals(method)) {
            return true;
        }
        if (path.startsWith("/api/auth/") || path.equals("/actuator/health") || path.equals("/actuator/info")) {
            return true;
        }
        if (HttpMethod.GET.equals(method)) {
            return path.startsWith("/api/catalog/") || path.startsWith("/api/inventory/shows/");
        }
        return false;
    }

    private boolean isAdminOnlyEndpoint(String path) {
        return path.startsWith("/api/admin/");
    }

    private Mono<Void> writeError(
            ServerWebExchange exchange,
            HttpStatus status,
            String errorCode,
            String message
    ) {
        ServerHttpResponse response = exchange.getResponse();
        response.setStatusCode(status);
        response.getHeaders().setContentType(MediaType.APPLICATION_JSON);

        String path = exchange.getRequest().getURI().getPath();
        String correlationId = exchange.getRequest().getHeaders().getFirst(SecurityHeaders.HEADER_CORRELATION_ID);
        ErrorResponse body = ErrorResponse.of(status.value(), errorCode, message, path, correlationId);

        byte[] bytes;
        try {
            bytes = objectMapper.writeValueAsBytes(body);
        } catch (JsonProcessingException e) {
            bytes = ("{\"status\":" + status.value() + ",\"errorCode\":\"" + errorCode + "\"}")
                    .getBytes(StandardCharsets.UTF_8);
        }

        DataBuffer buffer = response.bufferFactory().wrap(bytes);
        return response.writeWith(Mono.just(buffer));
    }

    @Override
    public int getOrder() {
        return Ordered.HIGHEST_PRECEDENCE + 1;
    }
}
