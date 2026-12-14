package com.screenly.booking.config;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.screenly.common.dto.ErrorResponse;
import com.screenly.common.security.CorrelationIdUtils;
import com.screenly.common.security.InternalIdentityAssertionService;
import com.screenly.common.security.SecurityHeaders;
import jakarta.servlet.FilterChain;
import jakarta.servlet.ServletException;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.http.MediaType;
import org.springframework.security.authentication.UsernamePasswordAuthenticationToken;
import org.springframework.security.core.authority.SimpleGrantedAuthority;
import org.springframework.security.core.context.SecurityContextHolder;
import org.springframework.stereotype.Component;
import org.springframework.web.filter.OncePerRequestFilter;

import java.io.IOException;
import java.util.List;
import java.util.UUID;

/**
 * Verifies Gateway-signed HMAC-SHA256 internal identity assertions before populating SecurityContext.
 * Rejects direct requests lacking a valid signed assertion or bearing forged/mismatched identity headers.
 */
@Slf4j
@Component
@RequiredArgsConstructor
public class GatewayHeaderAuthFilter extends OncePerRequestFilter {

    private final InternalIdentityAssertionService assertionService;
    private final ObjectMapper objectMapper;

    @Override
    protected void doFilterInternal(
            HttpServletRequest request,
            HttpServletResponse response,
            FilterChain filterChain
    ) throws ServletException, IOException {
        String path = request.getRequestURI();
        if ("/actuator/health".equals(path) || "/actuator/info".equals(path)) {
            filterChain.doFilter(request, response);
            return;
        }

        String internalAssertion = request.getHeader(SecurityHeaders.HEADER_INTERNAL_AUTH);
        if (internalAssertion == null || internalAssertion.isBlank()) {
            filterChain.doFilter(request, response);
            return;
        }

        InternalIdentityAssertionService.VerifiedIdentity verified;
        try {
            verified = assertionService.verify(internalAssertion, request.getMethod(), path);
            validateConsistentForwardedHeaders(request, verified);
        } catch (InternalIdentityAssertionService.InvalidAssertionException | IllegalArgumentException ex) {
            SecurityContextHolder.clearContext();
            log.warn("Rejected invalid internal identity assertion for {} {}: {}",
                    request.getMethod(), path, ex.getMessage());
            writeUnauthorized(response, path, request.getHeader(SecurityHeaders.HEADER_CORRELATION_ID));
            return;
        }

        UsernamePasswordAuthenticationToken auth = new UsernamePasswordAuthenticationToken(
                verified.userId().toString(),
                null,
                List.of(new SimpleGrantedAuthority("ROLE_" + verified.role()))
        );
        auth.setDetails(verified.email());
        SecurityContextHolder.getContext().setAuthentication(auth);
        filterChain.doFilter(request, response);
    }

    private void validateConsistentForwardedHeaders(
            HttpServletRequest request,
            InternalIdentityAssertionService.VerifiedIdentity verified
    ) {
        String rawUserId = request.getHeader(SecurityHeaders.HEADER_USER_ID);
        if (rawUserId != null && !rawUserId.isBlank()) {
            UUID headerUserId = UUID.fromString(rawUserId.trim());
            if (!verified.userId().equals(headerUserId)) {
                throw new IllegalArgumentException("Forwarded X-User-Id does not match signed assertion");
            }
        }

        String rawRole = request.getHeader(SecurityHeaders.HEADER_USER_ROLE);
        if (rawRole != null && !rawRole.isBlank()) {
            String normalizedHeaderRole = InternalIdentityAssertionService.normalizeRole(rawRole);
            if (!verified.role().equals(normalizedHeaderRole)) {
                throw new IllegalArgumentException("Forwarded X-User-Role does not match signed assertion");
            }
        }

        String rawEmail = request.getHeader(SecurityHeaders.HEADER_USER_EMAIL);
        if (rawEmail != null && !rawEmail.isBlank()) {
            String normalizedHeaderEmail = InternalIdentityAssertionService.normalizeAndValidateEmail(rawEmail);
            if (!verified.email().equalsIgnoreCase(normalizedHeaderEmail)) {
                throw new IllegalArgumentException("Forwarded X-User-Email does not match signed assertion");
            }
        }
    }

    private void writeUnauthorized(HttpServletResponse response, String path, String rawCorrelationId) throws IOException {
        response.setStatus(HttpServletResponse.SC_UNAUTHORIZED);
        response.setContentType(MediaType.APPLICATION_JSON_VALUE);
        ErrorResponse body = ErrorResponse.of(
                401,
                "INVALID_INTERNAL_AUTH",
                "Missing or invalid internal identity assertion",
                path,
                CorrelationIdUtils.sanitizeOrNull(rawCorrelationId)
        );
        objectMapper.writeValue(response.getOutputStream(), body);
    }
}
