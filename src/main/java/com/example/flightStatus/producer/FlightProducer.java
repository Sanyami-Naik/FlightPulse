package com.example.flightStatus.producer;

import com.example.flightStatus.entity.FlightStatus;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;

@Service
public class FlightProducer {

    private final KafkaTemplate<String, FlightStatus> kafkaTemplate;

    public FlightProducer(KafkaTemplate<String, FlightStatus> kafkaTemplate) {
        this.kafkaTemplate = kafkaTemplate;
    }

    public void sendFlightUpdate(FlightStatus event) {
        kafkaTemplate.send("flight-updates", event.flightId(), event);
    }
}