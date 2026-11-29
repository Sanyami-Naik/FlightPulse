
package com.example.flightStatus.config;

import com.example.flightStatus.entity.FlightStatus;
import org.apache.kafka.common.TopicPartition;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.kafka.listener.DeadLetterPublishingRecoverer;
import org.springframework.util.backoff.FixedBackOff;

@Configuration
public class KafkaErrorConfig {

    @Bean
    public DefaultErrorHandler kafkaErrorHandler(
            KafkaTemplate<String, FlightStatus> kafkaTemplate) {

        System.out.println("CUSTOM KAFKA ERROR HANDLER CREATED");
        DeadLetterPublishingRecoverer recoverer =
                new DeadLetterPublishingRecoverer(
                        kafkaTemplate,
                        (record, exception) -> {

                            System.out.println(
                                    "DLQ | Failed event: "
                                            + record.key()
                                            + " | Reason: "
                                            + exception.getMessage()
                            );

                            // Flight events
                            if (record.topic().equals("flight-updates")) {
                                return new TopicPartition(
                                        "flight-updates.DLT",
                                        record.partition()
                                );
                            }

                            // Any other events
                            else {
                                return new TopicPartition(
                                        "other-events.DLT",
                                        record.partition()
                                );
                            }
                        }
                );

        // 2 retries, 2 seconds apart
        return new DefaultErrorHandler(
                recoverer,
                new FixedBackOff(2000L, 2L)
        );
    }
}
