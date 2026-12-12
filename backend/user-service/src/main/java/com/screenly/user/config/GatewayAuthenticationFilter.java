package com.screenly.user.config;

import com.screenly.common.security.SecurityHeaders;
import com.screenly.user.service.JwtService;
import io.jsonwebtoken.Claims;
import io.jsonwebtoken.JwtException;
import jakarta.servlet.FilterChain;
import jakarta.servlet.ServletException;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import lombok.RequiredArgsConstructor;
import org.springframework.http.HttpHeaders;
import org.springframework.security.authentication.UsernamePasswordAuthenticationToken;
import org.springframework.security.core.authority.SimpleGrantedAuthority;
import org.springframework.security.core.context.SecurityContextHolder;
import org.springframework.stereotype.Component;
import org.springframework.web.filter.OncePerRequestFilter;

import java.io.IOException;
import java.util.List;

/**
 * Authenticates requests either via Bearer JWT or verified identity headers propagated by API Gateway.
 */
@Component
@RequiredArgsConstructor
public class GatewayAuthenticationFilter extends OncePerRequestFilter {

    private static final String BEARER_PREFIX = "Bearer ";

    private final JwtService jwtService;

    @Override
    protected void doFilterInternal(
            HttpServletRequest request,
            HttpServletResponse response,
            FilterChain filterChain
    ) throws ServletException, IOException {
        if (SecurityContextHolder.getContext().getAuthentication() == null) {
            authenticateFromBearerOrGatewayHeaders(request);
        }
        filterChain.doFilter(request, response);
    }

    private void authenticateFromBearerOrGatewayHeaders(HttpServletRequest request) {
        String authHeader = request.getHeader(HttpHeaders.AUTHORIZATION);
        if (authHeader != null && authHeader.startsWith(BEARER_PREFIX)) {
            String token = authHeader.substring(BEARER_PREFIX.length()).trim();
            try {
                Claims claims = jwtService.parseClaims(token);
                String userId = claims.get("userId", String.class);
                String role = claims.get("role", String.class);
                setAuthentication(userId, role);
                return;
            } catch (JwtException | IllegalArgumentException ex) {
                SecurityContextHolder.clearContext();
                return;
            }
        }

        String headerUserId = request.getHeader(SecurityHeaders.HEADER_USER_ID);
        String headerRole = request.getHeader(SecurityHeaders.HEADER_USER_ROLE);
        if (headerUserId != null && !headerUserId.isBlank() && headerRole != null && !headerRole.isBlank()) {
            setAuthentication(headerUserId.trim(), headerRole.trim());
        }
    }

    private void setAuthentication(String userId, String role) {
        if (userId == null || userId.isBlank() || role == null || role.isBlank()) {
            return;
        }
        String authority = role.startsWith("ROLE_") ? role : "ROLE_" + role;
        UsernamePasswordAuthenticationToken auth = new UsernamePasswordAuthenticationToken(
                userId,
                null,
                List.of(new SimpleGrantedAuthority(authority))
        );
        SecurityContextHolder.getContext().setAuthentication(auth);
    }
}
