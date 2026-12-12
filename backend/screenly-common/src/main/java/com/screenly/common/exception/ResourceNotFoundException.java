package com.screenly.common.exception;

/**
 * Thrown when a requested domain resource cannot be found (HTTP 404).
 */
public class ResourceNotFoundException extends ScreenlyException {

    public ResourceNotFoundException(String message) {
        super(404, "RESOURCE_NOT_FOUND", message);
    }
}
