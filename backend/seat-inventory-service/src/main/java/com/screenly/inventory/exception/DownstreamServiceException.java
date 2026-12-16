package com.screenly.inventory.exception;

import com.screenly.common.exception.ScreenlyException;

/**
 * Thrown when Event Catalog times out, rejects connectivity, or returns an unexpected server failure.
 */
public class DownstreamServiceException extends ScreenlyException {

    public DownstreamServiceException(String message) {
        super(503, "SERVICE_UNAVAILABLE", message);
    }

    public DownstreamServiceException(String message, Throwable cause) {
        super(503, "SERVICE_UNAVAILABLE", message, cause);
    }
}
