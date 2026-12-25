package com.screenly.payment.service;

import com.screenly.common.dto.PageResponse;
import com.screenly.payment.dto.request.InitiatePaymentRequest;
import com.screenly.payment.dto.request.ProviderCallbackRequest;
import com.screenly.payment.dto.response.PaymentResponse;
import com.screenly.payment.dto.response.PaymentStatusSummaryResponse;

import java.util.UUID;

public interface PaymentService {

    record InitiatePaymentResult(
            PaymentResponse payment,
            boolean replayed
    ) {
    }

    InitiatePaymentResult initiatePayment(
            InitiatePaymentRequest request,
            UUID userId,
            boolean isAdmin,
            String idempotencyKey,
            String correlationId
    );

    PaymentResponse handleProviderCallback(
            ProviderCallbackRequest request,
            String signature,
            String timestamp,
            String correlationId
    );

    PaymentResponse getPaymentById(UUID paymentId, UUID actorUserId, boolean isAdmin);

    PaymentResponse getPaymentByBookingId(UUID bookingId, UUID actorUserId, boolean isAdmin);

    PageResponse<PaymentResponse> listUserPayments(UUID userId, int page, int size, String sortBy, String sortDir);

    PaymentStatusSummaryResponse getInternalBookingPaymentSummary(UUID bookingId);

    PaymentStatusSummaryResponse triggerInternalRefund(UUID bookingId, String reason, String correlationId);

    PaymentStatusSummaryResponse triggerInternalRefund(
            UUID bookingId,
            String reason,
            boolean retryIfFailed,
            String correlationId
    );
}
