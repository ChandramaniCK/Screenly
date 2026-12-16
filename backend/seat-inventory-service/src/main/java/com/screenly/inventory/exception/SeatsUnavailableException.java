package com.screenly.inventory.exception;

import com.screenly.common.exception.ConflictException;

import java.util.List;

/**
 * Thrown when one or more requested seats cannot be locked because they are held or booked,
 * carrying the exact conflicting seat numbers for HTTP and Kafka diagnostics.
 */
public class SeatsUnavailableException extends ConflictException {

    private final List<String> conflictingSeats;

    public SeatsUnavailableException(String message, List<String> conflictingSeats) {
        super("SEATS_UNAVAILABLE", message);
        this.conflictingSeats = conflictingSeats != null ? List.copyOf(conflictingSeats) : List.of();
    }

    public List<String> getConflictingSeats() {
        return conflictingSeats;
    }
}
