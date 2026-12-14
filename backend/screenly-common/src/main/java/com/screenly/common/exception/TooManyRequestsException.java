package com.screenly.common.exception;

/**
 * Thrown when a client exceeds an active booking quota or request rate limit (HTTP 429).
 */
public class TooManyRequestsException extends ScreenlyException {

    public TooManyRequestsException(String message) {
        super(429, "TOO_MANY_REQUESTS", message);
    }

    public TooManyRequestsException(String errorCode, String message) {
        super(429, errorCode, message);
    }
}
