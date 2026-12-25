package com.screenly.payment.repository;

import com.screenly.payment.entity.PaymentExpectation;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.Optional;
import java.util.UUID;

public interface PaymentExpectationRepository extends JpaRepository<PaymentExpectation, UUID> {

    @Query(value = "SELECT * FROM payment_expectations WHERE booking_id = :bookingId FOR UPDATE", nativeQuery = true)
    Optional<PaymentExpectation> findForUpdateByBookingId(@Param("bookingId") UUID bookingId);

    @Modifying
    @Query(value = """
            INSERT INTO payment_expectations (
                booking_id, booking_reference, user_id, user_email, show_id, seat_numbers,
                expected_amount, currency, expires_at, status, terminal_event_type, terminal_reason, terminal_at,
                version, created_at, updated_at
            ) VALUES (
                :bookingId, :bookingReference, :userId, :userEmail, :showId, :seatNumbers,
                :expectedAmount, :currency, :expiresAt, :status, :terminalEventType, :terminalReason, :terminalAt,
                0, :now, :now
            )
            ON CONFLICT (booking_id) DO NOTHING
            """, nativeQuery = true)
    int insertIfAbsent(
            @Param("bookingId") UUID bookingId,
            @Param("bookingReference") String bookingReference,
            @Param("userId") UUID userId,
            @Param("userEmail") String userEmail,
            @Param("showId") UUID showId,
            @Param("seatNumbers") String seatNumbers,
            @Param("expectedAmount") BigDecimal expectedAmount,
            @Param("currency") String currency,
            @Param("expiresAt") Instant expiresAt,
            @Param("status") String status,
            @Param("terminalEventType") String terminalEventType,
            @Param("terminalReason") String terminalReason,
            @Param("terminalAt") Instant terminalAt,
            @Param("now") Instant now
    );
}
