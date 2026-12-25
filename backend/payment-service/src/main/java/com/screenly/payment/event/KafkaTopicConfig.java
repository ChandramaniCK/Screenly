package com.screenly.payment.event;

import com.screenly.common.event.KafkaTopics;
import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;

@Configuration
public class KafkaTopicConfig {

    public static final String PAYMENT_REFUNDED_TOPIC = "screenly.payment.refunded";

    @Bean
    public NewTopic paymentSuccessTopic() {
        return TopicBuilder.name(KafkaTopics.PAYMENT_SUCCESS).partitions(3).replicas(1).build();
    }

    @Bean
    public NewTopic paymentSuccessDltTopic() {
        return TopicBuilder.name(KafkaTopics.PAYMENT_SUCCESS + KafkaTopics.DLT_SUFFIX).partitions(3).replicas(1).build();
    }

    @Bean
    public NewTopic paymentFailedTopic() {
        return TopicBuilder.name(KafkaTopics.PAYMENT_FAILED).partitions(3).replicas(1).build();
    }

    @Bean
    public NewTopic paymentFailedDltTopic() {
        return TopicBuilder.name(KafkaTopics.PAYMENT_FAILED + KafkaTopics.DLT_SUFFIX).partitions(3).replicas(1).build();
    }

    @Bean
    public NewTopic paymentRefundedTopic() {
        return TopicBuilder.name(PAYMENT_REFUNDED_TOPIC).partitions(3).replicas(1).build();
    }

    @Bean
    public NewTopic paymentRefundedDltTopic() {
        return TopicBuilder.name(PAYMENT_REFUNDED_TOPIC + KafkaTopics.DLT_SUFFIX).partitions(3).replicas(1).build();
    }

    @Bean
    public NewTopic bookingCreatedTopic() {
        return TopicBuilder.name(KafkaTopics.BOOKING_CREATED).partitions(3).replicas(1).build();
    }

    @Bean
    public NewTopic bookingCreatedDltTopic() {
        return TopicBuilder.name(KafkaTopics.BOOKING_CREATED + KafkaTopics.DLT_SUFFIX).partitions(3).replicas(1).build();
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
    public NewTopic seatsExpiredTopic() {
        return TopicBuilder.name(KafkaTopics.SEATS_EXPIRED).partitions(3).replicas(1).build();
    }

    @Bean
    public NewTopic seatsExpiredDltTopic() {
        return TopicBuilder.name(KafkaTopics.SEATS_EXPIRED + KafkaTopics.DLT_SUFFIX).partitions(3).replicas(1).build();
    }
}
