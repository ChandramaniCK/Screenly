package com.screenly.booking;

import com.screenly.booking.dto.request.CreateBookingRequest;
import com.screenly.booking.dto.response.BookingResponse;
import com.screenly.booking.entity.Booking;
import com.screenly.booking.entity.BookingSeat;
import com.screenly.booking.entity.BookingStatus;
import com.screenly.booking.mapper.BookingMapper;
import jakarta.validation.ConstraintViolation;
import jakarta.validation.Validation;
import jakarta.validation.Validator;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.test.autoconfigure.web.servlet.AutoConfigureMockMvc;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.web.servlet.MockMvc;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.List;
import java.util.Set;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

@SpringBootTest
@AutoConfigureMockMvc
@ActiveProfiles("test")
class BookingFoundationContextTest {

    @Autowired
    private MockMvc mockMvc;

    @Autowired
    private BookingMapper bookingMapper;

    @Value("${spring.application.name}")
    private String applicationName;

    @Value("${server.port}")
    private int serverPort;

    @Value("${screenly.booking.reservation-ttl-seconds}")
    private int reservationTtlSeconds;

    @Value("${screenly.outbox.batch-size}")
    private int outboxBatchSize;

    @Value("${screenly.outbox.send-timeout-ms}")
    private long outboxSendTimeoutMs;

    @Value("${screenly.outbox.lease-duration-ms}")
    private long outboxLeaseDurationMs;

    private final Validator validator = Validation.buildDefaultValidatorFactory().getValidator();

    @Test
    void configurationPropertiesShouldLoadAndSecurityShouldProtectApiEndpoints() throws Exception {
        assertThat(applicationName).isEqualTo("booking-service");
        assertThat(serverPort).isEqualTo(8083);
        assertThat(reservationTtlSeconds).isEqualTo(300);
        assertThat(outboxBatchSize).isEqualTo(25);
        assertThat(outboxSendTimeoutMs).isEqualTo(3000L);
        assertThat(outboxLeaseDurationMs).isEqualTo(90000L);
        assertThat(outboxLeaseDurationMs)
                .isGreaterThanOrEqualTo((long) outboxBatchSize * outboxSendTimeoutMs + 15000L);

        mockMvc.perform(get("/actuator/health"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.status").value("UP"));

        mockMvc.perform(get("/api/bookings/me"))
                .andExpect(status().isUnauthorized())
                .andExpect(jsonPath("$.errorCode").value("UNAUTHORIZED"));
    }

    @Test
    void mapperShouldConvertBookingEntityAndSeatsWithoutExposingJpaTypes() {
        UUID bookingId = UUID.randomUUID();
        Booking booking = Booking.builder()
                .id(bookingId)
                .bookingReference("SCR-20261214-MAP1")
                .userId(UUID.randomUUID())
                .userEmail("user@screenly.dev")
                .showId(UUID.randomUUID())
                .eventId(UUID.randomUUID())
                .eventTitle("Neon Echoes")
                .venueName("Harbour Arena")
                .screenName("Main Hall")
                .showStartTime(Instant.now())
                .totalAmount(new BigDecimal("600.00"))
                .currency("INR")
                .status(BookingStatus.PENDING_SEAT_LOCK)
                .expiresAt(Instant.now().plusSeconds(300))
                .build();
        booking.addSeat(BookingSeat.builder()
                .id(UUID.randomUUID()).seatNumber("C1").seatTier("VIP").price(new BigDecimal("600.00"))
                .build());

        BookingResponse response = bookingMapper.toBookingResponse(booking);
        assertThat(response.id()).isEqualTo(bookingId);
        assertThat(response.bookingReference()).isEqualTo("SCR-20261214-MAP1");
        assertThat(response.seats()).hasSize(1);
        assertThat(response.seats().getFirst().seatNumber()).isEqualTo("C1");
    }

    @Test
    void createBookingRequestShouldEnforceValidationConstraints() {
        CreateBookingRequest emptySeats = new CreateBookingRequest(UUID.randomUUID(), List.of());
        Set<ConstraintViolation<CreateBookingRequest>> violations = validator.validate(emptySeats);
        assertThat(violations).isNotEmpty();

        CreateBookingRequest tooManySeats = new CreateBookingRequest(
                UUID.randomUUID(),
                List.of("A1", "A2", "A3", "A4", "A5", "A6", "A7", "A8", "A9", "A10", "A11")
        );
        assertThat(validator.validate(tooManySeats)).isNotEmpty();
    }
}
