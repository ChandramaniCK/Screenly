package com.screenly.user.service.impl;

import com.screenly.common.exception.ConflictException;
import com.screenly.common.exception.UnauthorizedException;
import com.screenly.user.dto.request.LoginRequest;
import com.screenly.user.dto.request.RegisterRequest;
import com.screenly.user.dto.response.AuthResponse;
import com.screenly.user.entity.User;
import com.screenly.user.entity.UserRole;
import com.screenly.user.mapper.UserMapper;
import com.screenly.user.repository.UserRepository;
import com.screenly.user.service.JwtService;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.InjectMocks;
import org.mockito.Mock;
import org.mockito.Spy;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.security.crypto.password.PasswordEncoder;

import java.time.Instant;
import java.util.Optional;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
class AuthServiceImplTest {

    @Mock
    private UserRepository userRepository;

    @Mock
    private PasswordEncoder passwordEncoder;

    @Mock
    private JwtService jwtService;

    @Spy
    private UserMapper userMapper = new UserMapper();

    @InjectMocks
    private AuthServiceImpl authService;

    @Test
    void registerShouldCreateUserAndReturnJwt() {
        RegisterRequest request = new RegisterRequest(
                "Aarav Sharma",
                "Aarav@Screenly.dev",
                "Password@123",
                "+919876543210",
                "Bengaluru"
        );

        when(userRepository.existsByEmailIgnoreCase("aarav@screenly.dev")).thenReturn(false);
        when(passwordEncoder.encode("Password@123")).thenReturn("$2a$10$hashed");
        when(userRepository.save(any(User.class))).thenAnswer(inv -> {
            User u = inv.getArgument(0);
            u.setId(UUID.randomUUID());
            u.setCreatedAt(Instant.now());
            u.setUpdatedAt(Instant.now());
            u.setActive(true);
            return u;
        });
        when(jwtService.generateToken(any(User.class))).thenReturn("mock-jwt-token");
        when(jwtService.getExpirationMs()).thenReturn(86400000L);

        AuthResponse response = authService.register(request);

        assertThat(response.accessToken()).isEqualTo("mock-jwt-token");
        assertThat(response.tokenType()).isEqualTo("Bearer");
        assertThat(response.user().email()).isEqualTo("aarav@screenly.dev");
        assertThat(response.user().role()).isEqualTo(UserRole.USER);
    }

    @Test
    void registerShouldThrowConflictWhenEmailAlreadyExists() {
        RegisterRequest request = new RegisterRequest("Aarav", "aarav@screenly.dev", "Password@123", null, null);
        when(userRepository.existsByEmailIgnoreCase("aarav@screenly.dev")).thenReturn(true);

        assertThatThrownBy(() -> authService.register(request))
                .isInstanceOf(ConflictException.class)
                .hasMessageContaining("already exists");
    }

    @Test
    void loginShouldThrowUnauthorizedOnInvalidPassword() {
        User user = User.builder()
                .id(UUID.randomUUID())
                .email("aarav@screenly.dev")
                .passwordHash("$2a$10$hashed")
                .role(UserRole.USER)
                .active(true)
                .build();

        when(userRepository.findByEmailIgnoreCase("aarav@screenly.dev")).thenReturn(Optional.of(user));
        when(passwordEncoder.matches("wrong-pass", "$2a$10$hashed")).thenReturn(false);

        assertThatThrownBy(() -> authService.login(new LoginRequest("aarav@screenly.dev", "wrong-pass")))
                .isInstanceOf(UnauthorizedException.class);
    }
}
