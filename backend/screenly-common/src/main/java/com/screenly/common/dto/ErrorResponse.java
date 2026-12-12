package com.screenly.common.dto;

import com.fasterxml.jackson.annotation.JsonInclude;

import java.time.Instant;
import java.util.Map;

/**
 * Standard error response returned by @RestControllerAdvice exception handlers.
 */
@JsonInclude(JsonInclude.Include.NON_NULL)
public record ErrorResponse(
        int status,
        String errorCode,
        String message,
        String path,
        Instant timestamp,
        String traceId,
        Map<String, String> validationErrors
) {
    public static ErrorResponse of(int status, String errorCode, String message, String path, String traceId) {
        return new ErrorResponse(status, errorCode, message, path, Instant.now(), traceId, null);
    }

    public static ErrorResponse validation(
            int status,
            String errorCode,
            String message,
            String path,
            String traceId,
            Map<String, String> validationErrors
    ) {
        return new ErrorResponse(status, errorCode, message, path, Instant.now(), traceId, validationErrors);
    }
}
