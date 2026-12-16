package com.screenly.inventory.config;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.screenly.common.dto.ErrorResponse;
import com.screenly.common.security.CorrelationIdUtils;
import com.screenly.common.security.SecurityHeaders;
import jakarta.servlet.http.HttpServletResponse;
import lombok.RequiredArgsConstructor;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.http.HttpMethod;
import org.springframework.http.MediaType;
import org.springframework.security.config.annotation.method.configuration.EnableMethodSecurity;
import org.springframework.security.config.annotation.web.builders.HttpSecurity;
import org.springframework.security.config.annotation.web.configurers.AbstractHttpConfigurer;
import org.springframework.security.config.http.SessionCreationPolicy;
import org.springframework.security.web.SecurityFilterChain;
import org.springframework.security.web.authentication.UsernamePasswordAuthenticationFilter;

@Configuration
@EnableMethodSecurity
@RequiredArgsConstructor
public class SecurityConfig {

    private final GatewayHeaderAuthFilter gatewayHeaderAuthFilter;
    private final ObjectMapper objectMapper;

    @Bean
    public SecurityFilterChain securityFilterChain(HttpSecurity http) throws Exception {
        return http
                .csrf(AbstractHttpConfigurer::disable)
                .sessionManagement(session -> session.sessionCreationPolicy(SessionCreationPolicy.STATELESS))
                .authorizeHttpRequests(auth -> auth
                        .requestMatchers("/actuator/health", "/actuator/info").permitAll()
                        .requestMatchers(HttpMethod.GET, "/api/inventory/shows/**").permitAll()
                        .requestMatchers("/api/inventory/reservations/**").hasRole(SecurityHeaders.ROLE_INTERNAL_SERVICE)
                        .anyRequest().authenticated()
                )
                .exceptionHandling(ex -> ex
                        .authenticationEntryPoint((request, response, authException) -> {
                            response.setStatus(HttpServletResponse.SC_UNAUTHORIZED);
                            response.setContentType(MediaType.APPLICATION_JSON_VALUE);
                            ErrorResponse body = ErrorResponse.of(
                                    401,
                                    "UNAUTHORIZED",
                                    "Authentication is required",
                                    request.getRequestURI(),
                                    CorrelationIdUtils.sanitizeOrNull(request.getHeader(SecurityHeaders.HEADER_CORRELATION_ID))
                            );
                            objectMapper.writeValue(response.getOutputStream(), body);
                        })
                        .accessDeniedHandler((request, response, accessDeniedException) -> {
                            response.setStatus(HttpServletResponse.SC_FORBIDDEN);
                            response.setContentType(MediaType.APPLICATION_JSON_VALUE);
                            ErrorResponse body = ErrorResponse.of(
                                    403,
                                    "FORBIDDEN",
                                    "You do not have permission to perform this action",
                                    request.getRequestURI(),
                                    CorrelationIdUtils.sanitizeOrNull(request.getHeader(SecurityHeaders.HEADER_CORRELATION_ID))
                            );
                            objectMapper.writeValue(response.getOutputStream(), body);
                        })
                )
                .addFilterBefore(gatewayHeaderAuthFilter, UsernamePasswordAuthenticationFilter.class)
                .build();
    }
}
