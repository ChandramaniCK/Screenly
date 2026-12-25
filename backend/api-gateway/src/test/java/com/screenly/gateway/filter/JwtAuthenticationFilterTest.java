package com.screenly.gateway.filter;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import com.screenly.common.security.InternalIdentityAssertionService;
import com.screenly.common.security.SecurityHeaders;
import com.screenly.gateway.config.JwtProperties;
import io.jsonwebtoken.Jwts;
import io.jsonwebtoken.security.Keys;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.cloud.gateway.filter.GatewayFilterChain;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpMethod;
import org.springframework.http.HttpStatus;
import org.springframework.http.server.reactive.ServerHttpRequest;
import org.springframework.mock.http.server.reactive.MockServerHttpRequest;
import org.springframework.mock.http.server.reactive.MockServerHttpResponse;
import org.springframework.mock.web.server.MockServerWebExchange;
import org.springframework.web.server.ServerWebExchange;
import reactor.core.publisher.Mono;

import javax.crypto.SecretKey;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.time.Clock;
import java.util.Date;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

class JwtAuthenticationFilterTest {

    private static final String SECRET = "screenly-super-secret-dev-jwt-key-change-in-production-2026";
    private static final String INTERNAL_SECRET = "screenly-internal-auth-test-secret-minimum-32-chars!!";

    private JwtAuthenticationFilter jwtFilter;
    private CorrelationIdFilter correlationIdFilter;
    private InternalIdentityAssertionService assertionService;
    private SecretKey signingKey;

    @BeforeEach
    void setUp() {
        ObjectMapper mapper = new ObjectMapper().registerModule(new JavaTimeModule());
        assertionService = new InternalIdentityAssertionService(INTERNAL_SECRET, 60L, 15L, Clock.systemUTC());
        jwtFilter = new JwtAuthenticationFilter(new JwtProperties(SECRET), assertionService, mapper);
        correlationIdFilter = new CorrelationIdFilter();
        signingKey = Keys.hmacShaKeyFor(SECRET.getBytes(StandardCharsets.UTF_8));
    }

    @Test
    void publicEndpointShouldPassAndStripSpoofedIdentityAndInternalAuthHeaders() {
        MockServerHttpRequest request = MockServerHttpRequest.post("/api/auth/login")
                .header(SecurityHeaders.HEADER_USER_ID, "spoofed-id")
                .header(SecurityHeaders.HEADER_USER_ROLE, "ADMIN")
                .header(SecurityHeaders.HEADER_INTERNAL_AUTH, "forged-assertion")
                .header(SecurityHeaders.HEADER_INTERNAL_SERVICE_AUTH, "forged-service-assertion")
                .header(SecurityHeaders.HEADER_INTERNAL_SERVICE_NAME, "booking-service")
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
        assertThat(forwarded.get().getRequest().getHeaders().containsKey(SecurityHeaders.HEADER_INTERNAL_AUTH)).isFalse();
        assertThat(forwarded.get().getRequest().getHeaders().containsKey(SecurityHeaders.HEADER_INTERNAL_SERVICE_AUTH)).isFalse();
        assertThat(forwarded.get().getRequest().getHeaders().containsKey(SecurityHeaders.HEADER_INTERNAL_SERVICE_NAME)).isFalse();
    }

    @Test
    void protectedEndpointWithoutTokenShouldReturn401() {
        MockServerHttpRequest request = MockServerHttpRequest.get("/api/bookings").build();
        MockServerWebExchange exchange = MockServerWebExchange.from(request);

        jwtFilter.filter(exchange, ex -> Mono.empty()).block();

        assertThat(exchange.getResponse().getStatusCode()).isEqualTo(HttpStatus.UNAUTHORIZED);
    }

    @Test
    void protectedEndpointWithExpiredBadSignatureOrInvalidClaimsJwtShouldReturn401() {
        String validUuid = UUID.randomUUID().toString();
        SecretKey wrongKey = Keys.hmacShaKeyFor(
                "different-wrong-signing-key-minimum-32-bytes-long!!".getBytes(StandardCharsets.UTF_8)
        );
        Date past = new Date(System.currentTimeMillis() - 120_000L);
        Date future = new Date(System.currentTimeMillis() + 60_000L);

        List<String> invalidTokens = List.of(
                // Expired JWT
                Jwts.builder().subject("user@screenly.dev").claim("userId", validUuid).claim("role", "USER")
                        .issuedAt(new Date(past.getTime() - 60_000L)).expiration(past).signWith(signingKey).compact(),
                // Wrong HMAC signature
                Jwts.builder().subject("user@screenly.dev").claim("userId", validUuid).claim("role", "USER")
                        .issuedAt(new Date()).expiration(future).signWith(wrongKey).compact(),
                // Missing userId claim
                Jwts.builder().subject("user@screenly.dev").claim("role", "USER")
                        .issuedAt(new Date()).expiration(future).signWith(signingKey).compact(),
                // Non-UUID userId claim
                Jwts.builder().subject("user@screenly.dev").claim("userId", "not-a-uuid").claim("role", "USER")
                        .issuedAt(new Date()).expiration(future).signWith(signingKey).compact(),
                // Missing role claim
                Jwts.builder().subject("user@screenly.dev").claim("userId", validUuid)
                        .issuedAt(new Date()).expiration(future).signWith(signingKey).compact(),
                // Invalid email subject
                Jwts.builder().subject("invalid-email").claim("userId", validUuid).claim("role", "USER")
                        .issuedAt(new Date()).expiration(future).signWith(signingKey).compact()
        );

        for (String badToken : invalidTokens) {
            MockServerWebExchange exchange = MockServerWebExchange.from(
                    MockServerHttpRequest.get("/api/bookings")
                            .header(HttpHeaders.AUTHORIZATION, "Bearer " + badToken)
                            .build()
            );
            AtomicBoolean forwarded = new AtomicBoolean(false);
            jwtFilter.filter(exchange, ex -> {
                forwarded.set(true);
                return Mono.empty();
            }).block();
            assertThat(forwarded.get()).isFalse();
            assertThat(exchange.getResponse().getStatusCode()).isEqualTo(HttpStatus.UNAUTHORIZED);
        }
    }

    @Test
    void protectedEndpointWithValidUserTokenShouldReplaceSpoofedHeadersAndSignInternalAssertion() {
        String userId = UUID.randomUUID().toString();
        String token = createToken(userId, "user@screenly.dev", "USER");

        MockServerHttpRequest request = MockServerHttpRequest.post("/api/bookings")
                .header(HttpHeaders.AUTHORIZATION, "Bearer " + token)
                .header(SecurityHeaders.HEADER_USER_ID, UUID.randomUUID().toString())
                .header(SecurityHeaders.HEADER_USER_ROLE, "ADMIN")
                .header(SecurityHeaders.HEADER_USER_EMAIL, "spoofed@evil.dev")
                .header(SecurityHeaders.HEADER_INTERNAL_AUTH, "spoofed-assertion")
                .header(SecurityHeaders.HEADER_INTERNAL_SERVICE_AUTH, "spoofed-service-assertion")
                .header(SecurityHeaders.HEADER_INTERNAL_SERVICE_NAME, "booking-service")
                .build();
        MockServerWebExchange exchange = MockServerWebExchange.from(request);

        AtomicReference<ServerWebExchange> forwarded = new AtomicReference<>();
        jwtFilter.filter(exchange, ex -> {
            forwarded.set(ex);
            return Mono.empty();
        }).block();

        assertThat(forwarded.get()).isNotNull();
        HttpHeaders outHeaders = forwarded.get().getRequest().getHeaders();
        assertThat(outHeaders.getFirst(SecurityHeaders.HEADER_USER_ID)).isEqualTo(userId);
        assertThat(outHeaders.getFirst(SecurityHeaders.HEADER_USER_EMAIL)).isEqualTo("user@screenly.dev");
        assertThat(outHeaders.getFirst(SecurityHeaders.HEADER_USER_ROLE)).isEqualTo("USER");

        String signed = outHeaders.getFirst(SecurityHeaders.HEADER_INTERNAL_AUTH);
        assertThat(outHeaders.containsKey(SecurityHeaders.HEADER_INTERNAL_SERVICE_AUTH)).isFalse();
        assertThat(outHeaders.containsKey(SecurityHeaders.HEADER_INTERNAL_SERVICE_NAME)).isFalse();
        assertThat(signed).isNotBlank().isNotEqualTo("spoofed-assertion");
        InternalIdentityAssertionService.VerifiedIdentity verified =
                assertionService.verify(signed, "POST", "/api/bookings");
        assertThat(verified.userId()).isEqualTo(UUID.fromString(userId));
        assertThat(verified.role()).isEqualTo("USER");
        assertThat(verified.email()).isEqualTo("user@screenly.dev");
    }

    @Test
    void internalInventoryRoutesShouldBlockUnauthenticatedUserAndAdminAcrossAllMethods() {
        String userToken = createToken(UUID.randomUUID().toString(), "user@screenly.dev", "USER");
        String adminToken = createToken(UUID.randomUUID().toString(), "admin@screenly.dev", "ADMIN");
        List<HttpMethod> methods = List.of(HttpMethod.GET, HttpMethod.POST, HttpMethod.PUT, HttpMethod.PATCH, HttpMethod.DELETE);

        for (HttpMethod method : methods) {
            for (String path : List.of("/api/inventory/reservations", "/api/inventory/reservations/abc/release")) {
                // Unauthenticated
                MockServerWebExchange unauth = MockServerWebExchange.from(MockServerHttpRequest.method(method, path).build());
                jwtFilter.filter(unauth, ex -> Mono.empty()).block();
                assertThat(unauth.getResponse().getStatusCode()).isEqualTo(HttpStatus.FORBIDDEN);

                // Authenticated USER
                MockServerWebExchange userEx = MockServerWebExchange.from(MockServerHttpRequest.method(method, path)
                        .header(HttpHeaders.AUTHORIZATION, "Bearer " + userToken).build());
                jwtFilter.filter(userEx, ex -> Mono.empty()).block();
                assertThat(userEx.getResponse().getStatusCode()).isEqualTo(HttpStatus.FORBIDDEN);

                // Authenticated ADMIN
                MockServerWebExchange adminEx = MockServerWebExchange.from(MockServerHttpRequest.method(method, path)
                        .header(HttpHeaders.AUTHORIZATION, "Bearer " + adminToken).build());
                jwtFilter.filter(adminEx, ex -> Mono.empty()).block();
                assertThat(adminEx.getResponse().getStatusCode()).isEqualTo(HttpStatus.FORBIDDEN);
            }
        }

        // Public show seat map & catalog GET routes remain allowed
        for (String publicPath : List.of(
                "/api/inventory/shows/" + UUID.randomUUID(),
                "/api/inventory/shows/" + UUID.randomUUID() + "/seats",
                "/api/catalog/events",
                "/api/catalog/cities"
        )) {
            MockServerWebExchange publicEx = MockServerWebExchange.from(
                    MockServerHttpRequest.get(publicPath).build());
            AtomicReference<ServerWebExchange> forwarded = new AtomicReference<>();
            jwtFilter.filter(publicEx, ex -> {
                forwarded.set(ex);
                return Mono.empty();
            }).block();
            assertThat(forwarded.get()).isNotNull();
        }
    }

    @Test
    void percentEncodedInventoryAndAdminPathsShouldNotBypassRestrictions() {
        String userToken = createToken(UUID.randomUUID().toString(), "user@screenly.dev", "USER");
        String adminToken = createToken(UUID.randomUUID().toString(), "admin@screenly.dev", "ADMIN");
        UUID bookingId = UUID.randomUUID();

        // Encoded inventory and reservation segments stay 403 for unauthenticated, USER, and ADMIN across methods
        List<String> encodedInventoryPaths = List.of(
                "/api/%69nventory/reservations",
                "/api/inventory/%72eservations/" + bookingId,
                "/api/inventory/%72eservations/" + bookingId + "/release"
        );
        for (HttpMethod method : List.of(HttpMethod.GET, HttpMethod.POST, HttpMethod.PUT, HttpMethod.PATCH, HttpMethod.DELETE)) {
            for (String path : encodedInventoryPaths) {
                for (String auth : new String[]{null, userToken, adminToken}) {
                    MockServerHttpRequest.BaseBuilder<?> req = MockServerHttpRequest.method(method, URI.create(path));
                    if (auth != null) {
                        req.header(HttpHeaders.AUTHORIZATION, "Bearer " + auth);
                    }
                    MockServerWebExchange exchange = MockServerWebExchange.from(req.build());
                    AtomicBoolean forwarded = new AtomicBoolean(false);
                    jwtFilter.filter(exchange, ex -> {
                        forwarded.set(true);
                        return Mono.empty();
                    }).block();
                    assertThat(forwarded.get()).isFalse();
                    assertThat(exchange.getResponse().getStatusCode()).isEqualTo(HttpStatus.FORBIDDEN);
                }
            }
        }

        // Encoded admin segments require ADMIN authentication (401 unauth, 403 USER, allowed ADMIN)
        String encodedAdminPath = "/api/%61dmin/catalog/events";
        MockServerWebExchange unauthAdmin = MockServerWebExchange.from(
                MockServerHttpRequest.method(HttpMethod.POST, URI.create(encodedAdminPath)).build());
        jwtFilter.filter(unauthAdmin, ex -> Mono.empty()).block();
        assertThat(unauthAdmin.getResponse().getStatusCode()).isEqualTo(HttpStatus.UNAUTHORIZED);

        MockServerWebExchange userAdmin = MockServerWebExchange.from(
                MockServerHttpRequest.method(HttpMethod.POST, URI.create(encodedAdminPath))
                        .header(HttpHeaders.AUTHORIZATION, "Bearer " + userToken)
                        .build());
        jwtFilter.filter(userAdmin, ex -> Mono.empty()).block();
        assertThat(userAdmin.getResponse().getStatusCode()).isEqualTo(HttpStatus.FORBIDDEN);

        MockServerWebExchange realAdmin = MockServerWebExchange.from(
                MockServerHttpRequest.method(HttpMethod.POST, URI.create(encodedAdminPath))
                        .header(HttpHeaders.AUTHORIZATION, "Bearer " + adminToken)
                        .build());
        AtomicReference<ServerWebExchange> adminForwarded = new AtomicReference<>();
        jwtFilter.filter(realAdmin, ex -> {
            adminForwarded.set(ex);
            return Mono.empty();
        }).block();
        assertThat(adminForwarded.get()).isNotNull();
        assertThat(adminForwarded.get().getRequest().getHeaders().getFirst(SecurityHeaders.HEADER_USER_ROLE))
                .isEqualTo("ADMIN");
    }

    @Test
    void traversalDoubleSlashBackslashMatrixAndMalformedEncodedPathsShouldFailClosedWith400() {
        String adminToken = createToken(UUID.randomUUID().toString(), "admin@screenly.dev", "ADMIN");
        UUID id = UUID.randomUUID();
        List<String> dangerousPaths = List.of(
                "/api/inventory/shows/../reservations/" + id,
                "/api/inventory/shows/./" + id,
                "/api/catalog/../admin/catalog/events",
                "/api/inventory/shows/%2e%2e/reservations/" + id,
                "/api/inventory/shows/%2e%2e%2freservations/" + id,
                "/api/inventory/shows/%252e%252e/reservations/" + id,
                "/api/inventory//reservations",
                "/api//admin/catalog/events",
                "/api/inventory/shows/%5c../reservations/" + id,
                "/api/inventory%5Creservations",
                "/api/inventory/shows/" + id + ";v=1",
                "/api/admin;bypass=1/catalog/events",
                "/api/inventory/shows/" + id + "%3Bv=1"
        );

        for (String path : dangerousPaths) {
            URI rawUri = URI.create(path);
            MockServerWebExchange unauth = MockServerWebExchange.from(
                    MockServerHttpRequest.method(HttpMethod.GET, rawUri).build());
            AtomicBoolean forwarded = new AtomicBoolean(false);
            jwtFilter.filter(unauth, ex -> {
                forwarded.set(true);
                return Mono.empty();
            }).block();
            assertThat(forwarded.get()).as("Unauthenticated bypass for path: %s", path).isFalse();
            assertThat(unauth.getResponse().getStatusCode()).as("Status for path: %s", path).isEqualTo(HttpStatus.BAD_REQUEST);

            MockServerWebExchange authed = MockServerWebExchange.from(
                    MockServerHttpRequest.method(HttpMethod.POST, rawUri)
                            .header(HttpHeaders.AUTHORIZATION, "Bearer " + adminToken)
                            .build()
            );
            AtomicBoolean authedForwarded = new AtomicBoolean(false);
            jwtFilter.filter(authed, ex -> {
                authedForwarded.set(true);
                return Mono.empty();
            }).block();
            assertThat(authedForwarded.get()).as("Authenticated bypass for path: %s", path).isFalse();
            assertThat(authed.getResponse().getStatusCode()).as("Authed status for path: %s", path).isEqualTo(HttpStatus.BAD_REQUEST);
        }

        // Literal backslashes, malformed percent encoding, and invalid UTF-8 sequences
        for (String invalidRaw : List.of(
                "/api/inventory\\reservations",
                "/api/inventory/%ZZ",
                "/api/inventory/shows/%2",
                "/api/inventory/shows/%FF",
                "/api/inventory/shows/%00"
        )) {
            assertThat(JwtAuthenticationFilter.validateAndDecodePath(invalidRaw))
                    .as("Expected fail-closed null for raw path: %s", invalidRaw)
                    .isNull();

            ServerWebExchange mockExchange = mockExchangeWithRawPath(invalidRaw);
            AtomicBoolean forwarded = new AtomicBoolean(false);
            jwtFilter.filter(mockExchange, ex -> {
                forwarded.set(true);
                return Mono.empty();
            }).block();
            assertThat(forwarded.get()).isFalse();
            assertThat(mockExchange.getResponse().getStatusCode()).isEqualTo(HttpStatus.BAD_REQUEST);
        }
    }

    @Test
    void legitimateBookingRequestsWithQueryParamsShouldSignConsistentHmacPath() {
        UUID userId = UUID.randomUUID();
        String token = createToken(userId.toString(), "user@screenly.dev", "USER");
        MockServerWebExchange exchange = MockServerWebExchange.from(
                MockServerHttpRequest.get("/api/bookings?page=0&size=20")
                        .header(HttpHeaders.AUTHORIZATION, "Bearer " + token)
                        .build()
        );

        AtomicReference<ServerWebExchange> forwarded = new AtomicReference<>();
        jwtFilter.filter(exchange, ex -> {
            forwarded.set(ex);
            return Mono.empty();
        }).block();

        assertThat(forwarded.get()).isNotNull();
        String signed = forwarded.get().getRequest().getHeaders().getFirst(SecurityHeaders.HEADER_INTERNAL_AUTH);
        InternalIdentityAssertionService.VerifiedIdentity verified =
                assertionService.verify(signed, "GET", "/api/bookings");
        assertThat(verified.userId()).isEqualTo(userId);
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
    void internalPaymentAndCallbackEndpointsShouldBeBlockedExternallyEvenForAdminAndEncodedPaths() {
        String adminToken = createToken(UUID.randomUUID().toString(), "admin@screenly.dev", "ADMIN");
        List<String> blockedPaths = List.of(
                "/api/payments/internal",
                "/api/payments/internal/bookings/" + UUID.randomUUID(),
                "/api/payments/internal/bookings/" + UUID.randomUUID() + "/refund",
                "/api/payments/callbacks/provider",
                "/api/PAYMENTS/INTERNAL/bookings/" + UUID.randomUUID()
        );
        for (String path : blockedPaths) {
            MockServerWebExchange exchange = MockServerWebExchange.from(
                    MockServerHttpRequest.post(path)
                            .header(HttpHeaders.AUTHORIZATION, "Bearer " + adminToken)
                            .build()
            );
            AtomicBoolean forwarded = new AtomicBoolean(false);
            jwtFilter.filter(exchange, ex -> {
                forwarded.set(true);
                return Mono.empty();
            }).block();
            assertThat(forwarded.get()).isFalse();
            assertThat(exchange.getResponse().getStatusCode()).isEqualTo(HttpStatus.FORBIDDEN);
        }

        for (String encodedBypass : List.of(
                "/api/payments/%69nternal/bookings/" + UUID.randomUUID(),
                "/api/payments/show/../internal/bookings/" + UUID.randomUUID(),
                "/api/payments/%63allbacks/provider"
        )) {
            ServerWebExchange exchange = mockExchangeWithRawPath(encodedBypass);
            org.springframework.http.server.RequestPath reqPath =
                    org.springframework.http.server.RequestPath.parse(encodedBypass, "");
            when(exchange.getRequest().getMethod()).thenReturn(HttpMethod.POST);
            when(exchange.getRequest().getPath()).thenReturn(reqPath);
            AtomicBoolean forwarded = new AtomicBoolean(false);
            jwtFilter.filter(exchange, ex -> {
                forwarded.set(true);
                return Mono.empty();
            }).block();
            assertThat(forwarded.get()).isFalse();
            assertThat(exchange.getResponse().getStatusCode()).isIn(HttpStatus.BAD_REQUEST, HttpStatus.FORBIDDEN);
        }

        // Standard authenticated payment routes remain forwarded
        MockServerWebExchange allowed = MockServerWebExchange.from(
                MockServerHttpRequest.post("/api/payments")
                        .header(HttpHeaders.AUTHORIZATION, "Bearer " + adminToken)
                        .build()
        );
        AtomicBoolean forwarded = new AtomicBoolean(false);
        jwtFilter.filter(allowed, ex -> {
            forwarded.set(true);
            return Mono.empty();
        }).block();
        assertThat(forwarded.get()).isTrue();
    }

    @Test
    void correlationIdFilterShouldGenerateHeaderWhenMissingOversizedOrContainsCrlf() {
        for (String badId : List.of("", "a".repeat(129), "corr\r\nInjected: bad", "bad space!")) {
            MockServerWebExchange exchange = MockServerWebExchange.from(
                    MockServerHttpRequest.get("/api/catalog/events")
                            .header(SecurityHeaders.HEADER_CORRELATION_ID, badId)
                            .build()
            );
            AtomicReference<ServerWebExchange> forwarded = new AtomicReference<>();
            correlationIdFilter.filter(exchange, ex -> {
                forwarded.set(ex);
                return Mono.empty();
            }).block();

            String requestCorrId = forwarded.get().getRequest().getHeaders().getFirst(SecurityHeaders.HEADER_CORRELATION_ID);
            String responseCorrId = exchange.getResponse().getHeaders().getFirst(SecurityHeaders.HEADER_CORRELATION_ID);
            assertThat(UUID.fromString(requestCorrId)).isNotNull();
            assertThat(responseCorrId).isEqualTo(requestCorrId);
        }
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

    private ServerWebExchange mockExchangeWithRawPath(String rawPath) {
        ServerWebExchange exchange = mock(ServerWebExchange.class);
        ServerHttpRequest req = mock(ServerHttpRequest.class);
        URI uri = mock(URI.class);
        MockServerHttpResponse response = new MockServerHttpResponse();
        ServerHttpRequest.Builder cleanBuilder = mock(ServerHttpRequest.Builder.class);
        when(uri.getRawPath()).thenReturn(rawPath);
        when(uri.getPath()).thenReturn(rawPath);
        when(req.getURI()).thenReturn(uri);
        when(req.getHeaders()).thenReturn(new HttpHeaders());
        when(req.mutate()).thenReturn(cleanBuilder);
        when(cleanBuilder.headers(org.mockito.ArgumentMatchers.any())).thenReturn(cleanBuilder);
        when(exchange.getRequest()).thenReturn(req);
        when(exchange.getResponse()).thenReturn(response);
        return exchange;
    }
}
