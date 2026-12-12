package com.screenly.common.exception;

/**
 * Thrown when an authenticated user lacks required permissions (HTTP 403).
 */
public class ForbiddenException extends ScreenlyException {

    public ForbiddenException(String message) {
        super(403, "FORBIDDEN", message);
    }
}
