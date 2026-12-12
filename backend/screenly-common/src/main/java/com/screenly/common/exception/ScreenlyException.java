package com.screenly.common.exception;

/**
 * Base runtime exception for Screenly domain and application errors.
 * Stores HTTP status code and machine-readable errorCode without coupling to Servlet/WebFlux APIs.
 */
public abstract class ScreenlyException extends RuntimeException {

    private final int status;
    private final String errorCode;

    protected ScreenlyException(int status, String errorCode, String message) {
        super(message);
        this.status = status;
        this.errorCode = errorCode;
    }

    protected ScreenlyException(int status, String errorCode, String message, Throwable cause) {
        super(message, cause);
        this.status = status;
        this.errorCode = errorCode;
    }

    public int getStatus() {
        return status;
    }

    public String getErrorCode() {
        return errorCode;
    }
}
