package com.screenly.inventory.config;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.screenly.common.dto.ErrorResponse;
import com.screenly.common.security.CorrelationIdUtils;
import com.screenly.common.security.InternalIdentityAssertionService;
import com.screenly.common.security.InternalServiceAssertionService;
import com.screenly.common.security.SecurityHeaders;
import jakarta.servlet.FilterChain;
import jakarta.servlet.ServletException;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.http.MediaType;
import org.springframework.security.authentication.UsernamePasswordAuthenticationToken;
import org.springframework.security.core.GrantedAuthority;
import org.springframework.security.core.authority.SimpleGrantedAuthority;
import org.springframework.security.core.context.SecurityContextHolder;
import org.springframework.stereotype.Component;
import org.springframework.web.filter.OncePerRequestFilter;

import java.io.IOException;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;

/**
 * Verifies signed internal service-to-service assertions (X-Internal-Service-Auth) and Gateway user identity
 * assertions (X-Internal-Auth) before populating SecurityContext. Raw X-User-* or X-Internal-Service headers
 * are never treated as authentication without their corresponding HMAC-SHA256 assertion.
 */
@Slf4j
@Component
@RequiredArgsConstructor
public class GatewayHeaderAuthFilter extends OncePerRequestFilter {

    private final InternalIdentityAssertionService assertionService;
    private final InternalServiceAssertionService serviceAssertionService;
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

        String serviceAssertion = request.getHeader(SecurityHeaders.HEADER_INTERNAL_SERVICE_AUTH);
        String userAssertion = request.getHeader(SecurityHeaders.HEADER_INTERNAL_AUTH);
        boolean hasServiceAssertion = serviceAssertion != null && !serviceAssertion.isBlank();
        boolean hasUserAssertion = userAssertion != null && !userAssertion.isBlank();

        if (!hasServiceAssertion && !hasUserAssertion) {
            filterChain.doFilter(request, response);
            return;
        }

        try {
            if (hasServiceAssertion) {
                UsernamePasswordAuthenticationToken auth = authenticateServiceRequest(
                        request, path, serviceAssertion, userAssertion, hasUserAssertion
                );
                SecurityContextHolder.getContext().setAuthentication(auth);
            } else {
                InternalIdentityAssertionService.VerifiedIdentity verifiedUser =
                        assertionService.verify(userAssertion, request.getMethod(), path);
                validateConsistentForwardedUserHeaders(request, verifiedUser);

                UsernamePasswordAuthenticationToken auth = new UsernamePasswordAuthenticationToken(
                        verifiedUser.userId().toString(),
                        null,
                        List.of(new SimpleGrantedAuthority("ROLE_" + verifiedUser.role()))
                );
                auth.setDetails(verifiedUser.email());
                SecurityContextHolder.getContext().setAuthentication(auth);
            }
        } catch (InternalIdentityAssertionService.InvalidAssertionException
                 | InternalServiceAssertionService.InvalidServiceAssertionException
                 | IllegalArgumentException ex) {
            SecurityContextHolder.clearContext();
            log.warn("Rejected invalid internal assertion for {} {}: {}",
                    request.getMethod(), path, ex.getMessage());
            writeUnauthorized(response, path, request.getHeader(SecurityHeaders.HEADER_CORRELATION_ID));
            return;
        }

        filterChain.doFilter(request, response);
    }

    private UsernamePasswordAuthenticationToken authenticateServiceRequest(
            HttpServletRequest request,
            String path,
            String serviceAssertion,
            String userAssertion,
            boolean hasUserAssertion
    ) {
        InternalServiceAssertionService.VerifiedService verifiedService =
                serviceAssertionService.verify(serviceAssertion, request.getMethod(), path);

        String rawServiceName = request.getHeader(SecurityHeaders.HEADER_INTERNAL_SERVICE_NAME);
        if (rawServiceName != null && !rawServiceName.isBlank()) {
            String normalizedServiceHeader = InternalServiceAssertionService.normalizeServiceName(rawServiceName);
            if (!verifiedService.serviceName().equals(normalizedServiceHeader)) {
                throw new IllegalArgumentException("Forwarded X-Internal-Service does not match signed service assertion");
            }
        }

        List<GrantedAuthority> authorities = new ArrayList<>();
        authorities.add(new SimpleGrantedAuthority("ROLE_" + SecurityHeaders.ROLE_INTERNAL_SERVICE));

        Map<String, String> details = new LinkedHashMap<>();
        details.put("service", verifiedService.serviceName());

        if (hasUserAssertion) {
            InternalIdentityAssertionService.VerifiedIdentity verifiedUser =
                    assertionService.verify(userAssertion, request.getMethod(), path);
            validateConsistentForwardedUserHeaders(request, verifiedUser);
            details.put("auditUserId", verifiedUser.userId().toString());
            details.put("auditUserRole", verifiedUser.role());
        } else {
            String rawAuditUserId = request.getHeader(SecurityHeaders.HEADER_USER_ID);
            if (rawAuditUserId != null && !rawAuditUserId.isBlank()) {
                // Only valid UUID format is preserved for audit tracing; never elevated to a user principal/role.
                UUID auditUserId = UUID.fromString(rawAuditUserId.trim());
                details.put("auditUserId", auditUserId.toString());
            }
        }

        UsernamePasswordAuthenticationToken auth = new UsernamePasswordAuthenticationToken(
                "service:" + verifiedService.serviceName(),
                null,
                authorities
        );
        auth.setDetails(Map.copyOf(details));
        return auth;
    }

    private void validateConsistentForwardedUserHeaders(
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
