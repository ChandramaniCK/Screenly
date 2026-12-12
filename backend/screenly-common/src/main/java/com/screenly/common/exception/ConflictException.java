package com.screenly.common.exception;

/**
 * Thrown when a request conflicts with current resource state (HTTP 409), e.g., duplicate email or seat already locked.
 */
public class ConflictException extends ScreenlyException {

    public ConflictException(String message) {
        super(409, "CONFLICT", message);
    }

    public ConflictException(String errorCode, String message) {
        super(409, errorCode, message);
    }
}
