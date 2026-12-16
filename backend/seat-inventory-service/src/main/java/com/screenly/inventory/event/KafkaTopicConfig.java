package com.screenly.inventory.event;

import com.screenly.common.event.KafkaTopics;
import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;

@Configuration
public class KafkaTopicConfig {

    public static final String SEAT_RESERVATION_REQUESTED_TOPIC = "screenly.booking.seat-reservation-requested";

    @Bean
    public NewTopic showCreatedTopic() {
        return TopicBuilder.name(KafkaTopics.SHOW_CREATED).partitions(3).replicas(1).build();
    }

    @Bean
    public NewTopic showCreatedDltTopic() {
        return TopicBuilder.name(KafkaTopics.SHOW_CREATED + KafkaTopics.DLT_SUFFIX).partitions(3).replicas(1).build();
    }

    @Bean
    public NewTopic seatReservationRequestedTopic() {
        return TopicBuilder.name(SEAT_RESERVATION_REQUESTED_TOPIC).partitions(3).replicas(1).build();
    }

    @Bean
    public NewTopic seatReservationRequestedDltTopic() {
        return TopicBuilder.name(SEAT_RESERVATION_REQUESTED_TOPIC + KafkaTopics.DLT_SUFFIX).partitions(3).replicas(1).build();
    }

    @Bean
    public NewTopic seatsReservedTopic() {
        return TopicBuilder.name(KafkaTopics.SEATS_RESERVED).partitions(3).replicas(1).build();
    }

    @Bean
    public NewTopic seatsReservedDltTopic() {
        return TopicBuilder.name(KafkaTopics.SEATS_RESERVED + KafkaTopics.DLT_SUFFIX).partitions(3).replicas(1).build();
    }

    @Bean
    public NewTopic seatsReservationFailedTopic() {
        return TopicBuilder.name(KafkaTopics.SEATS_RESERVATION_FAILED).partitions(3).replicas(1).build();
    }

    @Bean
    public NewTopic seatsReservationFailedDltTopic() {
        return TopicBuilder.name(KafkaTopics.SEATS_RESERVATION_FAILED + KafkaTopics.DLT_SUFFIX).partitions(3).replicas(1).build();
    }

    @Bean
    public NewTopic seatsExpiredTopic() {
        return TopicBuilder.name(KafkaTopics.SEATS_EXPIRED).partitions(3).replicas(1).build();
    }

    @Bean
    public NewTopic seatsExpiredDltTopic() {
        return TopicBuilder.name(KafkaTopics.SEATS_EXPIRED + KafkaTopics.DLT_SUFFIX).partitions(3).replicas(1).build();
    }

    @Bean
    public NewTopic bookingCancelledTopic() {
        return TopicBuilder.name(KafkaTopics.BOOKING_CANCELLED).partitions(3).replicas(1).build();
    }

    @Bean
    public NewTopic bookingCancelledDltTopic() {
        return TopicBuilder.name(KafkaTopics.BOOKING_CANCELLED + KafkaTopics.DLT_SUFFIX).partitions(3).replicas(1).build();
    }

    @Bean
    public NewTopic bookingExpiredTopic() {
        return TopicBuilder.name(KafkaTopics.BOOKING_EXPIRED).partitions(3).replicas(1).build();
    }

    @Bean
    public NewTopic bookingExpiredDltTopic() {
        return TopicBuilder.name(KafkaTopics.BOOKING_EXPIRED + KafkaTopics.DLT_SUFFIX).partitions(3).replicas(1).build();
    }

    @Bean
    public NewTopic paymentFailedTopic() {
        return TopicBuilder.name(KafkaTopics.PAYMENT_FAILED).partitions(3).replicas(1).build();
    }

    @Bean
    public NewTopic paymentFailedDltTopic() {
        return TopicBuilder.name(KafkaTopics.PAYMENT_FAILED + KafkaTopics.DLT_SUFFIX).partitions(3).replicas(1).build();
    }
}
