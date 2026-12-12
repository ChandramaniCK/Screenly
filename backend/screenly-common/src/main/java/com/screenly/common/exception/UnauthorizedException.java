package com.screenly.common.exception;

/**
 * Thrown when authentication fails or credentials are invalid (HTTP 401).
 */
public class UnauthorizedException extends ScreenlyException {

    public UnauthorizedException(String message) {
        super(401, "UNAUTHORIZED", message);
    }
}
