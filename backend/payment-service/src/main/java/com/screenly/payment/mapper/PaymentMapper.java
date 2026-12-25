package com.screenly.payment.mapper;

import com.screenly.payment.dto.response.PaymentResponse;
import com.screenly.payment.dto.response.PaymentStatusSummaryResponse;
import com.screenly.payment.dto.response.RefundResponse;
import com.screenly.payment.entity.Payment;
import com.screenly.payment.entity.PaymentExpectation;
import com.screenly.payment.entity.Refund;
import org.springframework.stereotype.Component;

@Component
public class PaymentMapper {

    public RefundResponse toRefundResponse(Refund refund) {
        if (refund == null) {
            return null;
        }
        return new RefundResponse(
                refund.getId(),
                refund.getPaymentId(),
                refund.getBookingId(),
                refund.getAmount(),
                refund.getCurrency(),
                refund.getStatus(),
                refund.getReason(),
                refund.getProviderRefundId(),
                refund.getRefundReference(),
                refund.getRetryCount(),
                refund.getLastError(),
                refund.getRefundedAt(),
                refund.getCreatedAt(),
                refund.getUpdatedAt()
        );
    }

    public PaymentResponse toPaymentResponse(Payment payment, Refund refund) {
        if (payment == null) {
            return null;
        }
        return new PaymentResponse(
                payment.getId(),
                payment.getBookingId(),
                payment.getBookingReference(),
                payment.getUserId(),
                payment.getShowId(),
                payment.getAmount(),
                payment.getCurrency(),
                payment.getPaymentMethod(),
                payment.getProviderName(),
                payment.getProviderPaymentId(),
                payment.getTransactionReference(),
                payment.getStatus(),
                payment.getFailureReason(),
                toRefundResponse(refund),
                payment.getPaidAt(),
                payment.getFailedAt(),
                payment.getCreatedAt(),
                payment.getUpdatedAt()
        );
    }

    public PaymentStatusSummaryResponse toSummaryResponse(
            PaymentExpectation expectation,
            Payment payment,
            Refund refund
    ) {
        return new PaymentStatusSummaryResponse(
                expectation.getBookingId(),
                expectation.getBookingReference(),
                expectation.getUserId(),
                expectation.getShowId(),
                expectation.getSeatNumberList(),
                expectation.getExpectedAmount(),
                expectation.getCurrency(),
                expectation.getExpiresAt(),
                expectation.getStatus(),
                expectation.getTerminalReason(),
                expectation.getTerminalAt(),
                toPaymentResponse(payment, refund)
        );
    }
}
