package com.screenly.booking;

import com.screenly.common.security.InternalIdentityAssertionService;
import com.screenly.common.security.SecurityHeaders;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.AutoConfigureMockMvc;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.web.servlet.MockMvc;

import java.util.UUID;

import static org.hamcrest.Matchers.matchesPattern;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.delete;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

@org.springframework.kafka.test.context.EmbeddedKafka(
        partitions = 1,
        bootstrapServersProperty = "spring.kafka.bootstrap-servers"
)
@SpringBootTest
@AutoConfigureMockMvc
@ActiveProfiles("test")
class BookingSecurityTrustBoundaryContextTest {

    @Autowired
    private MockMvc mockMvc;

    @Autowired
    private InternalIdentityAssertionService internalIdentityAssertionService;

    @Test
    void spoofedIdentityHeadersWithoutOrWithForgedGatewayAssertionShouldBeRejected() throws Exception {
        UUID userId = UUID.randomUUID();
        mockMvc.perform(get("/api/bookings")
                        .header(SecurityHeaders.HEADER_USER_ID, userId.toString())
                        .header(SecurityHeaders.HEADER_USER_ROLE, "USER")
                        .header(SecurityHeaders.HEADER_USER_EMAIL, "spoof@screenly.dev"))
                .andExpect(status().isUnauthorized())
                .andExpect(jsonPath("$.errorCode").value("UNAUTHORIZED"));

        mockMvc.perform(get("/api/bookings")
                        .header(SecurityHeaders.HEADER_USER_ID, userId.toString())
                        .header(SecurityHeaders.HEADER_USER_ROLE, "USER")
                        .header(SecurityHeaders.HEADER_USER_EMAIL, "spoof@screenly.dev")
                        .header(SecurityHeaders.HEADER_INTERNAL_AUTH, "forged.assertion.token"))
                .andExpect(status().isUnauthorized())
                .andExpect(jsonPath("$.errorCode").value("INVALID_INTERNAL_AUTH"));
    }

    @Test
    void validGatewayAssertionShouldAuthenticateEndToEndAndValidateHttpErrors() throws Exception {
        UUID userId = UUID.randomUUID();
        String email = "gateway-user@screenly.dev";
        String token = internalIdentityAssertionService.sign(
                userId, "USER", email, "GET", "/api/bookings"
        );

        mockMvc.perform(get("/api/bookings")
                        .header(SecurityHeaders.HEADER_USER_ID, userId.toString())
                        .header(SecurityHeaders.HEADER_USER_ROLE, "USER")
                        .header(SecurityHeaders.HEADER_USER_EMAIL, email)
                        .header(SecurityHeaders.HEADER_INTERNAL_AUTH, token)
                        .header(SecurityHeaders.HEADER_CORRELATION_ID, "bad$corr;id"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.success").value(true))
                .andExpect(jsonPath("$.traceId", matchesPattern("^[A-Za-z0-9_-]{1,128}$")))
                .andExpect(jsonPath("$.data.totalElements").value(0));

        // Oversized pagination parameter maps to 400 VALIDATION_FAILED
        mockMvc.perform(get("/api/bookings")
                        .param("size", "250")
                        .header(SecurityHeaders.HEADER_USER_ID, userId.toString())
                        .header(SecurityHeaders.HEADER_USER_ROLE, "USER")
                        .header(SecurityHeaders.HEADER_USER_EMAIL, email)
                        .header(SecurityHeaders.HEADER_INTERNAL_AUTH, token))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.errorCode").value("VALIDATION_FAILED"));

        // Unsupported HTTP method on /api/bookings maps to 405 METHOD_NOT_ALLOWED
        String deleteToken = internalIdentityAssertionService.sign(
                userId, "USER", email, "DELETE", "/api/bookings"
        );
        mockMvc.perform(delete("/api/bookings")
                        .header(SecurityHeaders.HEADER_USER_ID, userId.toString())
                        .header(SecurityHeaders.HEADER_USER_ROLE, "USER")
                        .header(SecurityHeaders.HEADER_USER_EMAIL, email)
                        .header(SecurityHeaders.HEADER_INTERNAL_AUTH, deleteToken))
                .andExpect(status().isMethodNotAllowed())
                .andExpect(jsonPath("$.errorCode").value("METHOD_NOT_ALLOWED"));
    }
}
