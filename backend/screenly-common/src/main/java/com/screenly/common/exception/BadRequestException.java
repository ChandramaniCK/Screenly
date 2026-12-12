package com.screenly.common.exception;

/**
 * Thrown for invalid business inputs or state transitions (HTTP 400).
 */
public class BadRequestException extends ScreenlyException {

    public BadRequestException(String message) {
        super(400, "BAD_REQUEST", message);
    }

    public BadRequestException(String errorCode, String message) {
        super(400, errorCode, message);
    }
}
