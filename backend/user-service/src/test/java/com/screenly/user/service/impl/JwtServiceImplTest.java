package com.screenly.user.service.impl;

import com.screenly.user.config.JwtProperties;
import com.screenly.user.entity.User;
import com.screenly.user.entity.UserRole;
import io.jsonwebtoken.Claims;
import org.junit.jupiter.api.Test;

import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

class JwtServiceImplTest {

    @Test
    void generateAndParseClaimsShouldPreserveSubjectUserIdAndRole() {
        JwtProperties properties = new JwtProperties(
                "screenly-super-secret-dev-jwt-key-change-in-production-2026",
                3600000L
        );
        JwtServiceImpl jwtService = new JwtServiceImpl(properties);

        UUID userId = UUID.randomUUID();
        User user = User.builder()
                .id(userId)
                .email("admin@screenly.dev")
                .role(UserRole.ADMIN)
                .build();

        String token = jwtService.generateToken(user);
        Claims claims = jwtService.parseClaims(token);

        assertThat(claims.getSubject()).isEqualTo("admin@screenly.dev");
        assertThat(claims.get("userId", String.class)).isEqualTo(userId.toString());
        assertThat(claims.get("role", String.class)).isEqualTo("ADMIN");
    }
}
