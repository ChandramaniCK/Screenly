package com.screenly.inventory.exception;

/**
 * Thrown when Event Catalog data required to materialize show inventory is missing or malformed.
 */
public class InvalidCatalogDataException extends IllegalArgumentException {

    public InvalidCatalogDataException(String message) {
        super(message);
    }

    public InvalidCatalogDataException(String message, Throwable cause) {
        super(message, cause);
    }
}
