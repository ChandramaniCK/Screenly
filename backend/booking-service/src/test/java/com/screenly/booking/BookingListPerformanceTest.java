package com.screenly.booking;

import com.screenly.booking.dto.response.BookingResponse;
import com.screenly.booking.dto.response.BookingSeatResponse;
import com.screenly.booking.entity.Booking;
import com.screenly.booking.entity.BookingSeat;
import com.screenly.booking.entity.BookingStatus;
import com.screenly.booking.entity.ReservationMode;
import com.screenly.booking.repository.BookingRepository;
import com.screenly.booking.service.BookingService;
import com.screenly.common.dto.PageResponse;
import com.screenly.common.security.InternalIdentityAssertionService;
import com.screenly.common.security.SecurityHeaders;
import jakarta.persistence.EntityManagerFactory;
import org.hibernate.SessionFactory;
import org.hibernate.stat.Statistics;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.AutoConfigureMockMvc;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.http.MediaType;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.request.MockHttpServletRequestBuilder;

import java.math.BigDecimal;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

@SpringBootTest
@AutoConfigureMockMvc
@ActiveProfiles("test")
class BookingListPerformanceTest {

    @Autowired
    private BookingService bookingService;

    @Autowired
    private BookingRepository bookingRepository;

    @Autowired
    private EntityManagerFactory entityManagerFactory;

    @Autowired
    private MockMvc mockMvc;

    @Autowired
    private InternalIdentityAssertionService assertionService;

    @Test
    void listUserBookingsShouldAvoidNPlusOneAtMaxPageSizeAndProduceConsistentPagesAndDtos() throws Exception {
        UUID userId = UUID.randomUUID();
        UUID otherUser = UUID.randomUUID();
        List<Booking> createdBookings = seedBookingsWithSeats(userId, 50, 3);
        Booking sampleBooking = createdBookings.getFirst();

        Statistics statistics = entityManagerFactory.unwrap(SessionFactory.class).getStatistics();
        statistics.setStatisticsEnabled(true);

        // 1. Empty user page: at most 1 bookings query and 0 seat queries
        statistics.clear();
        PageResponse<BookingResponse> emptyPage = bookingService.listUserBookings(otherUser, 0, 20);
        long emptyQueryCount = statistics.getPrepareStatementCount();
        assertThat(emptyPage.content()).isEmpty();
        assertThat(emptyQueryCount).isLessThanOrEqualTo(1L);

        // 2. Full max-size page (50 bookings x 3 seats = 150 seats): bounded <= 3 SQL statements (never N+1)
        statistics.clear();
        PageResponse<BookingResponse> maxPage = bookingService.listUserBookings(userId, 0, 50);
        long maxPageQueryCount = statistics.getPrepareStatementCount();
        assertThat(maxPage.content()).hasSize(50);
        assertThat(maxPage.totalElements()).isEqualTo(50);
        assertThat(maxPage.totalPages()).isEqualTo(1);
        assertThat(maxPage.last()).isTrue();
        assertThat(maxPageQueryCount).isLessThanOrEqualTo(3L);
        assertThat(maxPage.content()).allSatisfy(b ->
                assertThat(b.seats()).extracting(BookingSeatResponse::seatNumber).containsExactly("A1", "A2", "B1")
        );

        // 3. Multi-page stable pagination (size 20 -> pages 0, 1, 2 cover all 50 unique bookings)
        Set<UUID> pagedIds = new HashSet<>();
        PageResponse<BookingResponse> page0 = bookingService.listUserBookings(userId, 0, 20);
        PageResponse<BookingResponse> page1 = bookingService.listUserBookings(userId, 1, 20);
        PageResponse<BookingResponse> page2 = bookingService.listUserBookings(userId, 2, 20);
        assertThat(page0.content()).hasSize(20);
        assertThat(page0.last()).isFalse();
        assertThat(page1.content()).hasSize(20);
        assertThat(page1.last()).isFalse();
        assertThat(page2.content()).hasSize(10);
        assertThat(page2.last()).isTrue();
        page0.content().forEach(b -> pagedIds.add(b.id()));
        page1.content().forEach(b -> pagedIds.add(b.id()));
        page2.content().forEach(b -> pagedIds.add(b.id()));
        assertThat(pagedIds).hasSize(50);

        // 4. End-to-end HTTP checks: pagination boundaries, invalid sort, malformed reference, ownership & DTO consistency
        mockMvc.perform(signedGet("/api/bookings", userId, "USER", "owner@screenly.dev")
                        .param("page", "-1"))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.errorCode").value("VALIDATION_FAILED"));

        mockMvc.perform(signedGet("/api/bookings", userId, "USER", "owner@screenly.dev")
                        .param("size", "51"))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.errorCode").value("VALIDATION_FAILED"));

        mockMvc.perform(signedGet("/api/bookings", userId, "USER", "owner@screenly.dev")
                        .param("size", "0"))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.errorCode").value("VALIDATION_FAILED"));

        mockMvc.perform(signedGet("/api/bookings", userId, "USER", "owner@screenly.dev")
                        .param("sortBy", "invalidColumn"))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.errorCode").value("INVALID_SORT"));

        mockMvc.perform(signedGet("/api/bookings", userId, "USER", "owner@screenly.dev")
                        .param("sortDir", "diagonal"))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.errorCode").value("INVALID_SORT"));

        // Pagination boundaries size=1, size=50, past-last-page, showStartTime/status sorting, and >128 Idempotency-Key
        mockMvc.perform(signedGet("/api/bookings", userId, "USER", "owner@screenly.dev")
                        .param("page", "0")
                        .param("size", "1")
                        .param("sortBy", "showStartTime")
                        .param("sortDir", "asc"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.data.content.length()").value(1))
                .andExpect(jsonPath("$.data.size").value(1))
                .andExpect(jsonPath("$.data.totalElements").value(50))
                .andExpect(jsonPath("$.data.totalPages").value(50))
                .andExpect(jsonPath("$.data.last").value(false));

        mockMvc.perform(signedGet("/api/bookings", userId, "USER", "owner@screenly.dev")
                        .param("page", "0")
                        .param("size", "50")
                        .param("sortBy", "status")
                        .param("sortDir", "desc"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.data.content.length()").value(50))
                .andExpect(jsonPath("$.data.totalPages").value(1))
                .andExpect(jsonPath("$.data.last").value(true));

        mockMvc.perform(signedGet("/api/bookings", userId, "USER", "owner@screenly.dev")
                        .param("page", "10")
                        .param("size", "20"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.data.content").isEmpty())
                .andExpect(jsonPath("$.data.totalElements").value(50))
                .andExpect(jsonPath("$.data.last").value(true));

        String postToken = assertionService.sign(userId, "USER", "owner@screenly.dev", "POST", "/api/bookings");
        mockMvc.perform(post("/api/bookings")
                        .header(SecurityHeaders.HEADER_USER_ID, userId.toString())
                        .header(SecurityHeaders.HEADER_USER_ROLE, "USER")
                        .header(SecurityHeaders.HEADER_USER_EMAIL, "owner@screenly.dev")
                        .header(SecurityHeaders.HEADER_INTERNAL_AUTH, postToken)
                        .header("Idempotency-Key", "k".repeat(129))
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"showId\":\"" + UUID.randomUUID() + "\",\"seatNumbers\":[\"A1\"]}"))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.errorCode").value("INVALID_IDEMPOTENCY_KEY"));

        // Malformed booking references return 400
        String dashRefPath = "/api/bookings/reference/---";
        mockMvc.perform(signedGet(dashRefPath, userId, "USER", "owner@screenly.dev"))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.errorCode").value("VALIDATION_FAILED"));

        // Non-owner USER is forbidden on detail and reference; ADMIN & owner succeed with consistent DTOs
        String byIdPath = "/api/bookings/" + sampleBooking.getId();
        String byRefPath = "/api/bookings/reference/" + sampleBooking.getBookingReference().toLowerCase();

        mockMvc.perform(signedGet(byIdPath, otherUser, "USER", "other@screenly.dev"))
                .andExpect(status().isForbidden())
                .andExpect(jsonPath("$.errorCode").value("FORBIDDEN"));
        mockMvc.perform(signedGet(byRefPath, otherUser, "USER", "other@screenly.dev"))
                .andExpect(status().isForbidden())
                .andExpect(jsonPath("$.errorCode").value("FORBIDDEN"));

        mockMvc.perform(signedGet(byIdPath, userId, "USER", "owner@screenly.dev"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.data.bookingReference").value(sampleBooking.getBookingReference()))
                .andExpect(jsonPath("$.data.seats[0].seatNumber").value("A1"))
                .andExpect(jsonPath("$.data.idempotencyKey").doesNotExist())
                .andExpect(jsonPath("$.data.requestHash").doesNotExist())
                .andExpect(jsonPath("$.data.version").doesNotExist());

        mockMvc.perform(signedGet(byRefPath, otherUser, "ADMIN", "admin@screenly.dev"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.data.id").value(sampleBooking.getId().toString()))
                .andExpect(jsonPath("$.data.seats.length()").value(3));
    }

    private List<Booking> seedBookingsWithSeats(UUID userId, int bookingCount, int seatsPerBooking) {
        List<Booking> result = new ArrayList<>(bookingCount);
        String[] seatNames = {"B1", "A2", "A1"};
        Instant showStart = Instant.now().plus(2, ChronoUnit.HOURS);
        Instant expiresAt = Instant.now().plusSeconds(300);

        for (int i = 0; i < bookingCount; i++) {
            Booking booking = Booking.builder()
                    .bookingReference("SCR-20261214-" + String.format("%04X", i) + UUID.randomUUID().toString().substring(0, 4).toUpperCase())
                    .userId(userId)
                    .userEmail("owner@screenly.dev")
                    .showId(UUID.randomUUID())
                    .eventId(UUID.randomUUID())
                    .eventTitle("Performance Test Show")
                    .venueName("Grand IMAX")
                    .screenName("Audi 1")
                    .showStartTime(showStart)
                    .totalAmount(new BigDecimal("300.00"))
                    .currency("INR")
                    .status(BookingStatus.AWAITING_PAYMENT)
                    .reservationMode(ReservationMode.SYNC_HTTP)
                    .expiresAt(expiresAt)
                    .build();
            for (int s = 0; s < seatsPerBooking; s++) {
                booking.addSeat(BookingSeat.builder()
                        .seatNumber(seatNames[s])
                        .seatTier("REGULAR")
                        .price(new BigDecimal("100.00"))
                        .build());
            }
            result.add(booking);
        }
        return bookingRepository.saveAllAndFlush(result);
    }

    private MockHttpServletRequestBuilder signedGet(String path, UUID userId, String role, String email) {
        String token = assertionService.sign(userId, role, email, "GET", path);
        return get(path)
                .header(SecurityHeaders.HEADER_USER_ID, userId.toString())
                .header(SecurityHeaders.HEADER_USER_ROLE, role)
                .header(SecurityHeaders.HEADER_USER_EMAIL, email)
                .header(SecurityHeaders.HEADER_INTERNAL_AUTH, token);
    }
}
