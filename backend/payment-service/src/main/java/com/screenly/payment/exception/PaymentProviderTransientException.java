package com.screenly.payment.exception;

/**
 * Thrown when an external payment provider experiences a timeout, 5xx error, or transient connectivity failure.
 */
public class PaymentProviderTransientException extends RuntimeException {

    public PaymentProviderTransientException(String message) {
        super(message);
    }

    public PaymentProviderTransientException(String message, Throwable cause) {
        super(message, cause);
    }
}
