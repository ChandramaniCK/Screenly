package com.screenly.common.event;

/**
 * Centralized Kafka topic and Dead Letter Topic (DLT) naming constants.
 */
public final class KafkaTopics {

    private KafkaTopics() {
    }

    public static final String DLT_SUFFIX = ".DLT";

    public static final String SHOW_CREATED = "screenly.catalog.show-created";
    public static final String BOOKING_CREATED = "screenly.booking.created";
    public static final String SEATS_RESERVED = "screenly.inventory.seats-reserved";
    public static final String SEATS_RESERVATION_FAILED = "screenly.inventory.seats-reservation-failed";
    public static final String SEATS_EXPIRED = "screenly.inventory.seats-expired";
    public static final String PAYMENT_SUCCESS = "screenly.payment.success";
    public static final String PAYMENT_FAILED = "screenly.payment.failed";
    public static final String BOOKING_CONFIRMED = "screenly.booking.confirmed";
    public static final String BOOKING_CANCELLED = "screenly.booking.cancelled";
    public static final String BOOKING_EXPIRED = "screenly.booking.expired";
}
