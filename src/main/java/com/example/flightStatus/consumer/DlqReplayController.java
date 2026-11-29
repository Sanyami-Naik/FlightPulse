
package com.example.flightStatus.consumer;

import com.example.flightStatus.entity.FlightStatus;
import com.example.flightStatus.webhook.WebhookService;
import org.apache.kafka.clients.consumer.*;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.http.ResponseEntity;
import org.springframework.kafka.support.serializer.JacksonJsonDeserializer;
import org.springframework.web.bind.annotation.*;

import java.time.Duration;
import java.util.List;
import java.util.Properties;

@RestController
@RequestMapping("/api/admin/dlq")
public class DlqReplayController {

    private final WebhookService webhookService;
    private final String bootstrapServers;

    public DlqReplayController(
            WebhookService webhookService,
            @Value("${spring.kafka.bootstrap-servers}") String bootstrapServers) {
        this.webhookService = webhookService;
        this.bootstrapServers = bootstrapServers;
    }

    @PostMapping("/replay")
    public ResponseEntity<String> replay() {

        Properties props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(ConsumerConfig.GROUP_ID_CONFIG, "flight-dlt-manual-replay");
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false");
        props.put(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, "1");

        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG,
                StringDeserializer.class);

        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG,
                JacksonJsonDeserializer.class);

        props.put("spring.json.value.default.type", FlightStatus.class.getName());
        props.put("spring.json.trusted.packages",
                "com.example.flightStatus.entity");

        try (KafkaConsumer<String, FlightStatus> consumer =
                     new KafkaConsumer<>(props)) {

            consumer.subscribe(List.of("flight-updates.DLT"));

            for (int attempt = 0; attempt < 5; attempt++) {
                ConsumerRecords<String, FlightStatus> records =
                        consumer.poll(Duration.ofSeconds(2));

                for (ConsumerRecord<String, FlightStatus> record : records) {

                    webhookService.sendDelayNotification(record.value());

                    // Commit only after successful webhook delivery
                    consumer.commitSync();

                    System.out.println(
                            "DLQ RECOVERED | Flight: "
                                    + record.value().flightId()
                    );

                    return ResponseEntity.ok(
                            "Recovered flight: " + record.value().flightId()
                    );
                }
            }

            return ResponseEntity.ok("No pending DLT records");
        }
    }
}
