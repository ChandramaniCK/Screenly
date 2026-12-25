package com.screenly.gateway.filter;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.screenly.common.dto.ErrorResponse;
import com.screenly.common.security.CorrelationIdUtils;
import com.screenly.common.security.InternalIdentityAssertionService;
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
import java.io.ByteArrayOutputStream;
import java.nio.ByteBuffer;
import java.nio.charset.CharacterCodingException;
import java.nio.charset.CharsetDecoder;
import java.nio.charset.CodingErrorAction;
import java.nio.charset.StandardCharsets;
import java.util.Locale;
import java.util.UUID;

/**
 * Validates JWT Bearer tokens at the gateway edge, blocks external access to internal inventory routes,
 * strips spoofed identity/assertion headers, and forwards signed internal identity claims downstream.
 */
@Component
public class JwtAuthenticationFilter implements GlobalFilter, Ordered {

    private static final String BEARER_PREFIX = "Bearer ";

    private final SecretKey signingKey;
    private final InternalIdentityAssertionService internalAssertionService;
    private final ObjectMapper objectMapper;

    public JwtAuthenticationFilter(
            JwtProperties jwtProperties,
            InternalIdentityAssertionService internalAssertionService,
            ObjectMapper objectMapper
    ) {
        this.signingKey = Keys.hmacShaKeyFor(jwtProperties.secret().getBytes(StandardCharsets.UTF_8));
        this.internalAssertionService = internalAssertionService;
        this.objectMapper = objectMapper;
    }

    @Override
    public Mono<Void> filter(ServerWebExchange exchange, GatewayFilterChain chain) {
        ServerHttpRequest request = exchange.getRequest();
        // Always strip client-supplied identity and internal assertion headers before any branching.
        ServerHttpRequest.Builder cleanBuilder = request.mutate()
                .headers(headers -> {
                    headers.remove(SecurityHeaders.HEADER_USER_ID);
                    headers.remove(SecurityHeaders.HEADER_USER_EMAIL);
                    headers.remove(SecurityHeaders.HEADER_USER_ROLE);
                    headers.remove(SecurityHeaders.HEADER_INTERNAL_AUTH);
                    headers.remove(SecurityHeaders.HEADER_INTERNAL_SERVICE_AUTH);
                    headers.remove(SecurityHeaders.HEADER_INTERNAL_SERVICE_NAME);
                });

        String rawPath = request.getURI().getRawPath();
        String classifiedPath = validateAndDecodePath(rawPath);
        if (classifiedPath == null) {
            return writeError(
                    exchange,
                    HttpStatus.BAD_REQUEST,
                    "INVALID_REQUEST_PATH",
                    "Request path is malformed or invalid"
            );
        }

        String gatewayPath = request.getPath().pathWithinApplication().value();
        if (gatewayPath == null || !gatewayPath.startsWith("/")) {
            return writeError(
                    exchange,
                    HttpStatus.BAD_REQUEST,
                    "INVALID_REQUEST_PATH",
                    "Request path is malformed or invalid"
            );
        }

        HttpMethod method = request.getMethod();

        if (isBlockedInternalInventoryEndpoint(classifiedPath, method)) {
            return writeError(
                    exchange,
                    HttpStatus.FORBIDDEN,
                    "FORBIDDEN",
                    "External access to internal inventory endpoints is forbidden"
            );
        }

        if (isBlockedInternalPaymentEndpoint(classifiedPath, method)) {
            return writeError(
                    exchange,
                    HttpStatus.FORBIDDEN,
                    "FORBIDDEN",
                    "External access to internal payment endpoints is forbidden"
            );
        }

        if (isPublicEndpoint(classifiedPath, method)) {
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

        String rawUserId = claims.get("userId", String.class);
        String rawEmail = claims.getSubject();
        String rawRole = claims.get("role", String.class);

        UUID parsedUserId;
        String normalizedEmail;
        String normalizedRole;
        try {
            if (rawUserId == null || rawUserId.isBlank()) {
                throw new IllegalArgumentException("Missing userId claim");
            }
            parsedUserId = UUID.fromString(rawUserId.trim());
            normalizedEmail = InternalIdentityAssertionService.normalizeAndValidateEmail(rawEmail);
            normalizedRole = InternalIdentityAssertionService.normalizeRole(rawRole);
        } catch (IllegalArgumentException ex) {
            return writeError(exchange, HttpStatus.UNAUTHORIZED, "INVALID_TOKEN", "JWT token contains missing or invalid claims");
        }

        if (isAdminOnlyEndpoint(classifiedPath) && !SecurityHeaders.ROLE_ADMIN.equals(normalizedRole)) {
            return writeError(exchange, HttpStatus.FORBIDDEN, "FORBIDDEN", "Administrator role is required");
        }

        String methodName = method != null ? method.name() : "GET";
        String signedAssertion = internalAssertionService.sign(
                parsedUserId,
                normalizedRole,
                normalizedEmail,
                methodName,
                gatewayPath
        );

        ServerHttpRequest authenticatedRequest = cleanBuilder
                .header(SecurityHeaders.HEADER_USER_ID, parsedUserId.toString())
                .header(SecurityHeaders.HEADER_USER_EMAIL, normalizedEmail)
                .header(SecurityHeaders.HEADER_USER_ROLE, normalizedRole)
                .header(SecurityHeaders.HEADER_INTERNAL_AUTH, signedAssertion)
                .build();

        return chain.filter(exchange.mutate().request(authenticatedRequest).build());
    }

    static String validateAndDecodePath(String rawPath) {
        if (rawPath == null || rawPath.isEmpty() || !rawPath.startsWith("/")) {
            return null;
        }
        if (rawPath.indexOf('\\') >= 0
                || rawPath.indexOf(';') >= 0
                || rawPath.indexOf('?') >= 0
                || rawPath.indexOf('#') >= 0
                || rawPath.contains("//")) {
            return null;
        }

        ByteArrayOutputStream buffer = new ByteArrayOutputStream(rawPath.length());
        for (int i = 0; i < rawPath.length(); i++) {
            char ch = rawPath.charAt(i);
            if (ch <= 0x1F || ch == 0x7F || Character.isWhitespace(ch)) {
                return null;
            }
            if (ch == '%') {
                if (i + 2 >= rawPath.length()) {
                    return null;
                }
                int hi = Character.digit(rawPath.charAt(i + 1), 16);
                int lo = Character.digit(rawPath.charAt(i + 2), 16);
                if (hi < 0 || lo < 0) {
                    return null;
                }
                int decodedByte = (hi << 4) | lo;
                if (decodedByte <= 0x1F
                        || decodedByte == 0x7F
                        || decodedByte == '%'
                        || decodedByte == '/'
                        || decodedByte == '\\'
                        || decodedByte == ';'
                        || decodedByte == '?'
                        || decodedByte == '#') {
                    return null;
                }
                buffer.write(decodedByte);
                i += 2;
            } else {
                buffer.writeBytes(String.valueOf(ch).getBytes(StandardCharsets.UTF_8));
            }
        }

        String decoded;
        try {
            CharsetDecoder decoder = StandardCharsets.UTF_8.newDecoder()
                    .onMalformedInput(CodingErrorAction.REPORT)
                    .onUnmappableCharacter(CodingErrorAction.REPORT);
            decoded = decoder.decode(ByteBuffer.wrap(buffer.toByteArray())).toString();
        } catch (CharacterCodingException ex) {
            return null;
        }

        if (!decoded.startsWith("/")
                || decoded.indexOf('\\') >= 0
                || decoded.indexOf(';') >= 0
                || decoded.indexOf('?') >= 0
                || decoded.indexOf('#') >= 0
                || decoded.contains("//")) {
            return null;
        }
        for (int i = 0; i < decoded.length(); i++) {
            char ch = decoded.charAt(i);
            if (ch <= 0x1F || ch == 0x7F || Character.isWhitespace(ch)) {
                return null;
            }
        }
        String[] segments = decoded.substring(1).split("/", -1);
        for (String segment : segments) {
            if (".".equals(segment) || "..".equals(segment)) {
                return null;
            }
        }
        return decoded;
    }

    private boolean isBlockedInternalInventoryEndpoint(String path, HttpMethod method) {
        if (HttpMethod.OPTIONS.equals(method)) {
            return false;
        }
        String lower = path.toLowerCase(Locale.ROOT);
        if (lower.equals("/api/inventory") || lower.startsWith("/api/inventory/")) {
            // Only public show seat-map reads (GET /api/inventory/shows/**) are exposed externally.
            return !(HttpMethod.GET.equals(method) && lower.startsWith("/api/inventory/shows/"));
        }
        return false;
    }

    private boolean isBlockedInternalPaymentEndpoint(String path, HttpMethod method) {
        if (HttpMethod.OPTIONS.equals(method)) {
            return false;
        }
        String lower = path.toLowerCase(Locale.ROOT);
        return lower.equals("/api/payments/internal")
                || lower.startsWith("/api/payments/internal/")
                || lower.equals("/api/payments/callbacks")
                || lower.startsWith("/api/payments/callbacks/");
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
        return path.toLowerCase(Locale.ROOT).startsWith("/api/admin/");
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

        String path = exchange.getRequest().getURI().getRawPath() != null
                ? exchange.getRequest().getURI().getRawPath()
                : exchange.getRequest().getURI().getPath();
        String correlationId = CorrelationIdUtils.sanitizeOrNull(
                exchange.getRequest().getHeaders().getFirst(SecurityHeaders.HEADER_CORRELATION_ID)
        );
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
