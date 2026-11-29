
package com.example.flightStatus.webhook;

import com.example.flightStatus.entity.FlightStatus;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import org.springframework.stereotype.Service;
import org.springframework.web.client.RestClient;

@Service
public class WebhookService {

    private final RestClient restClient = RestClient.create();

    private final Counter successCounter;
    private final Counter failureCounter;

    public WebhookService(MeterRegistry meterRegistry) {

        this.successCounter = Counter.builder("flightpulse.webhooks.success")
                .description("Successful webhook deliveries")
                .register(meterRegistry);

        this.failureCounter = Counter.builder("flightpulse.webhooks.failed")
                .description("Failed webhook delivery attempts")
                .register(meterRegistry);
    }

    public void sendDelayNotification(FlightStatus event) {

        if ("DELAYED".equalsIgnoreCase(event.status())) {

            try {
                restClient.post()
                        .uri("http://localhost:8081/webhooks/flight-delay")
                        .body(event)
                        .retrieve()
                        .toBodilessEntity();

                successCounter.increment();

                System.out.println(
                        "WEBHOOK SENT | Flight: " + event.flightId()
                );

            } catch (RuntimeException ex) {

                failureCounter.increment();

                System.out.println(
                        "WEBHOOK FAILED | Flight: " + event.flightId()
                );

                throw ex;
            }
        }
    }
}
