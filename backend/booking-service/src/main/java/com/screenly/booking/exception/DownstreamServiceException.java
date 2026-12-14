package com.screenly.booking.exception;

import com.screenly.common.exception.ScreenlyException;

/**
 * Thrown when a downstream microservice (Event Catalog or Seat Inventory) times out or is unavailable (HTTP 503).
 */
public class DownstreamServiceException extends ScreenlyException {

    public DownstreamServiceException(String message) {
        super(503, "SERVICE_UNAVAILABLE", message);
    }

    public DownstreamServiceException(String message, Throwable cause) {
        super(503, "SERVICE_UNAVAILABLE", message, cause);
    }
}
