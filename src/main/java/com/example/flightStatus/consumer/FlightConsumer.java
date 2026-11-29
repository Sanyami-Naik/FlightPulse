
package com.example.flightStatus.consumer;

import com.example.flightStatus.entity.FlightEventDocument;
import com.example.flightStatus.entity.FlightStatus;
import com.example.flightStatus.repository.FlightEventRepository;
import com.example.flightStatus.webhook.WebhookService;

import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.stereotype.Component;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import java.util.concurrent.TimeUnit;

import java.time.Instant;
import java.util.UUID;

@Component
public class FlightConsumer {

    private final FlightEventRepository repository;
    private final WebhookService webhookService;
    private final Counter processedEventsCounter;
    private final Timer processingTimer;

    public FlightConsumer(
            FlightEventRepository repository,
            WebhookService webhookService,
            MeterRegistry meterRegistry) {

        this.repository = repository;
        this.webhookService = webhookService;

        this.processedEventsCounter =
                Counter.builder("flightpulse.events.processed")
                        .description("Successfully processed flight events")
                        .register(meterRegistry);

        this.processingTimer = Timer.builder("flightpulse.processing.duration")
                .description("Kafka flight event processing duration")
                .register(meterRegistry);
    }

    @KafkaListener(
            topics = "flight-updates",
            groupId = "flight-processors",
            concurrency = "3"
    )

    public void consume(
            FlightStatus event,
            @Header(KafkaHeaders.RECEIVED_PARTITION) int partition,
            @Header(KafkaHeaders.OFFSET) long offset) {

        long start = System.nanoTime();

        try {
            System.out.println(
                    "Processing flight: " + event.flightId()
                            + " | Partition: " + partition
            );

            FlightEventDocument document = new FlightEventDocument(
                    "flight-updates-" + partition + "-" + offset,
                    event.flightId(),
                    event.airport(),
                    event.status(),
                    event.delayMinutes(),
                    Instant.now()
            );

            repository.save(document);

            System.out.println(
                    "Saved flight " + event.flightId() + " to MongoDB"
            );

            webhookService.sendDelayNotification(event);

            processedEventsCounter.increment();

        } finally {
            processingTimer.record(
                    System.nanoTime() - start,
                    TimeUnit.NANOSECONDS
            );
        }
    }

}
