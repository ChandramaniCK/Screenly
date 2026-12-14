package com.screenly.booking.event;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.screenly.common.event.KafkaTopics;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.common.PartitionInfo;
import org.apache.kafka.common.TopicPartition;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.ConcurrentKafkaListenerContainerFactory;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.listener.DeadLetterPublishingRecoverer;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.util.backoff.ExponentialBackOff;

import java.util.List;

/**
 * Configures exponential backoff retries and Dead Letter Topic routing for booking Kafka consumers.
 */
@Slf4j
@Configuration
public class KafkaConsumerConfig {

    @Bean
    public DefaultErrorHandler kafkaErrorHandler(KafkaTemplate<String, String> kafkaTemplate) {
        DeadLetterPublishingRecoverer recoverer = new DeadLetterPublishingRecoverer(
                kafkaTemplate,
                (record, ex) -> {
                    String dltTopic = record.topic() + KafkaTopics.DLT_SUFFIX;
                    int targetPartition = resolveDltPartition(kafkaTemplate, dltTopic, record.partition());
                    log.error("Routing failed Kafka record from {} partition {} offset {} to DLT {} (partition {}): {}",
                            record.topic(), record.partition(), record.offset(), dltTopic, targetPartition, ex.getMessage());
                    return new TopicPartition(dltTopic, targetPartition);
                }
        );

        ExponentialBackOff backOff = new ExponentialBackOff(1000L, 2.0);
        backOff.setMaxInterval(4000L);
        backOff.setMaxElapsedTime(7000L);

        DefaultErrorHandler errorHandler = new DefaultErrorHandler(recoverer, backOff);
        errorHandler.addNotRetryableExceptions(JsonProcessingException.class, IllegalArgumentException.class);
        return errorHandler;
    }

    @Bean
    public ConcurrentKafkaListenerContainerFactory<String, String> kafkaListenerContainerFactory(
            ConsumerFactory<String, String> consumerFactory,
            DefaultErrorHandler kafkaErrorHandler,
            @Value("${spring.kafka.listener.auto-startup:true}") boolean autoStartup
    ) {
        ConcurrentKafkaListenerContainerFactory<String, String> factory =
                new ConcurrentKafkaListenerContainerFactory<>();
        factory.setConsumerFactory(consumerFactory);
        factory.setCommonErrorHandler(kafkaErrorHandler);
        factory.setAutoStartup(autoStartup);
        return factory;
    }

    static int resolveDltPartition(
            KafkaTemplate<String, String> kafkaTemplate,
            String dltTopic,
            int sourcePartition
    ) {
        if (sourcePartition < 0) {
            return -1;
        }
        try {
            List<PartitionInfo> partitions = kafkaTemplate.partitionsFor(dltTopic);
            if (partitions != null && !partitions.isEmpty() && sourcePartition < partitions.size()) {
                return sourcePartition;
            }
        } catch (Exception ex) {
            log.debug("Could not inspect partition count for DLT topic {}: {}", dltTopic, ex.getMessage());
        }
        // Negative partition instructs DeadLetterPublishingRecoverer to let KafkaProducer choose a valid partition
        return -1;
    }
}
