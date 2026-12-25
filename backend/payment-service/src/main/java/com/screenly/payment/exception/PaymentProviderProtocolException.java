package com.screenly.payment.exception;

/**
 * Thrown when an external payment provider returns a malformed, incomplete, or mismatched response.
 */
public class PaymentProviderProtocolException extends RuntimeException {

    public PaymentProviderProtocolException(String message) {
        super(message);
    }
}
