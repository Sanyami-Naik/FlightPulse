
package com.example.flightStatus.webhook;

import com.example.flightStatus.entity.FlightStatus;
import org.springframework.web.bind.annotation.*;

@RestController
@RequestMapping("/webhooks")
public class WebhookController {

    @PostMapping("/flight-delay")
    public String receiveWebhook(@RequestBody FlightStatus event) {

        System.out.println(
                "WEBHOOK RECEIVED | Flight: " + event.flightId()
                        + " | Status: " + event.status()
        );

        return "Webhook received successfully";
    }
}
