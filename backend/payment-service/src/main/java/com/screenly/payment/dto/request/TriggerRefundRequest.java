package com.screenly.payment.dto.request;

import jakarta.validation.constraints.Size;

public record TriggerRefundRequest(
        @Size(max = 255, message = "reason must not exceed 255 characters")
        String reason,
        Boolean retryIfFailed
) {
    public TriggerRefundRequest(String reason) {
        this(reason, Boolean.FALSE);
    }
}
