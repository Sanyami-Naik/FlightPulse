package com.example.flightStatus.config;

import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;

@Configuration
public class KafkaTopicConfig {

    @Bean
    public NewTopic flightUpdatesTopic() {
        return TopicBuilder.name("flight-updates")
                .partitions(3)
                .replicas(1)
                .build();
    }


    @Bean
    public NewTopic flightUpdatesDlt() {
        return TopicBuilder.name("flight-updates.DLT")
                .partitions(3)
                .replicas(1)
                .build();
    }

}