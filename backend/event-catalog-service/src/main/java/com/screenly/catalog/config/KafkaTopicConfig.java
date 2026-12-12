package com.screenly.catalog.config;

import com.screenly.common.event.KafkaTopics;
import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;

@Configuration
public class KafkaTopicConfig {

    @Bean
    public NewTopic showCreatedTopic() {
        return TopicBuilder.name(KafkaTopics.SHOW_CREATED)
                .partitions(3)
                .replicas(1)
                .build();
    }
}
