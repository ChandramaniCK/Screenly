package com.screenly.user.controller;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.screenly.common.dto.PageResponse;
import com.screenly.common.security.SecurityHeaders;
import com.screenly.user.config.SecurityConfig;
import com.screenly.user.dto.request.LoginRequest;
import com.screenly.user.dto.request.RegisterRequest;
import com.screenly.user.dto.request.UpdateProfileRequest;
import com.screenly.user.dto.response.AuthResponse;
import com.screenly.user.dto.response.UserProfileResponse;
import com.screenly.user.entity.UserRole;
import com.screenly.user.service.AuthService;
import com.screenly.user.service.JwtService;
import com.screenly.user.service.UserService;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.WebMvcTest;
import org.springframework.context.annotation.Import;
import org.springframework.http.MediaType;
import org.springframework.test.context.bean.override.mockito.MockitoBean;
import org.springframework.test.web.servlet.MockMvc;

import java.time.Instant;
import java.util.List;
import java.util.UUID;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.when;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.put;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

@WebMvcTest(controllers = {AuthController.class, UserController.class})
@Import(SecurityConfig.class)
class AuthAndUserControllerTest {

    @Autowired
    private MockMvc mockMvc;

    @Autowired
    private ObjectMapper objectMapper;

    @MockitoBean
    private AuthService authService;

    @MockitoBean
    private UserService userService;

    @MockitoBean
    private JwtService jwtService;

    @Test
    void registerShouldReturn201OnValidPayload() throws Exception {
        UUID userId = UUID.randomUUID();
        UserProfileResponse profile = new UserProfileResponse(
                userId, "Maya Rao", "maya@screenly.dev", null, UserRole.USER, "Mumbai", true, Instant.now(), Instant.now()
        );
        when(authService.register(any(RegisterRequest.class)))
                .thenReturn(AuthResponse.bearer("jwt-123", 86400000L, profile));

        RegisterRequest request = new RegisterRequest("Maya Rao", "maya@screenly.dev", "StrongPass1!", null, "Mumbai");

        mockMvc.perform(post("/api/auth/register")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(objectMapper.writeValueAsString(request)))
                .andExpect(status().isCreated())
                .andExpect(jsonPath("$.success").value(true))
                .andExpect(jsonPath("$.data.accessToken").value("jwt-123"))
                .andExpect(jsonPath("$.data.user.email").value("maya@screenly.dev"));
    }

    @Test
    void loginShouldReturn200WithBearerToken() throws Exception {
        UUID userId = UUID.randomUUID();
        UserProfileResponse profile = new UserProfileResponse(
                userId, "Maya Rao", "maya@screenly.dev", null, UserRole.USER, "Mumbai", true, Instant.now(), Instant.now()
        );
        when(authService.login(any(LoginRequest.class)))
                .thenReturn(AuthResponse.bearer("jwt-login", 86400000L, profile));

        LoginRequest request = new LoginRequest("maya@screenly.dev", "StrongPass1!");

        mockMvc.perform(post("/api/auth/login")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(objectMapper.writeValueAsString(request)))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.success").value(true))
                .andExpect(jsonPath("$.data.accessToken").value("jwt-login"));
    }

    @Test
    void registerShouldReturn400WithValidationErrorsWhenInvalid() throws Exception {
        RegisterRequest invalid = new RegisterRequest("", "not-an-email", "123", null, null);

        mockMvc.perform(post("/api/auth/register")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(objectMapper.writeValueAsString(invalid)))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.errorCode").value("VALIDATION_FAILED"))
                .andExpect(jsonPath("$.validationErrors.email").exists())
                .andExpect(jsonPath("$.validationErrors.password").exists());
    }

    @Test
    void getAndUpdateProfileShouldSucceedForAuthenticatedUser() throws Exception {
        UUID userId = UUID.randomUUID();
        UserProfileResponse profile = new UserProfileResponse(
                userId, "Maya Rao", "maya@screenly.dev", "+919999999999", UserRole.USER, "Bengaluru", true, Instant.now(), Instant.now()
        );
        when(userService.getProfile(userId)).thenReturn(profile);
        when(userService.updateProfile(eq(userId), any(UpdateProfileRequest.class))).thenReturn(profile);

        mockMvc.perform(get("/api/users/me"))
                .andExpect(status().isUnauthorized())
                .andExpect(jsonPath("$.errorCode").value("UNAUTHORIZED"));

        mockMvc.perform(get("/api/users/me")
                        .header(SecurityHeaders.HEADER_USER_ID, userId.toString())
                        .header(SecurityHeaders.HEADER_USER_ROLE, "USER"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.data.email").value("maya@screenly.dev"));

        UpdateProfileRequest update = new UpdateProfileRequest("Maya Rao", "+919999999999", "Bengaluru");
        mockMvc.perform(put("/api/users/me")
                        .header(SecurityHeaders.HEADER_USER_ID, userId.toString())
                        .header(SecurityHeaders.HEADER_USER_ROLE, "USER")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(objectMapper.writeValueAsString(update)))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.data.preferredCity").value("Bengaluru"));
    }

    @Test
    void listUsersShouldEnforceAdminRole() throws Exception {
        UUID userId = UUID.randomUUID();
        when(userService.listUsers(0, 20))
                .thenReturn(new PageResponse<>(List.of(), 0, 20, 0, 0, true));

        mockMvc.perform(get("/api/users")
                        .header(SecurityHeaders.HEADER_USER_ID, userId.toString())
                        .header(SecurityHeaders.HEADER_USER_ROLE, "USER"))
                .andExpect(status().isForbidden())
                .andExpect(jsonPath("$.errorCode").value("FORBIDDEN"));

        mockMvc.perform(get("/api/users")
                        .header(SecurityHeaders.HEADER_USER_ID, userId.toString())
                        .header(SecurityHeaders.HEADER_USER_ROLE, "ADMIN"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.success").value(true));
    }
}
