package com.example.flightStatus.controller;

import com.example.flightStatus.entity.FlightEventDocument;
import com.example.flightStatus.entity.FlightStatus;
import com.example.flightStatus.producer.FlightProducer;
import com.example.flightStatus.repository.FlightEventRepository;
import org.springframework.web.bind.annotation.*;

import java.util.List;

@RestController
@RequestMapping("/api/flights")
public class FlightController {

    private final FlightProducer flightProducer;
    private final FlightEventRepository repository;

    public FlightController(FlightProducer flightProducer, FlightEventRepository repository) {
        this.flightProducer = flightProducer;
        this.repository = repository;
    }

    @PostMapping
    public String updateFlight(@RequestBody FlightStatus event) {
        flightProducer.sendFlightUpdate(event);
        return "Flight event submitted to Kafka";
    }

    @PostMapping("/batch")
    public String submitBatch(@RequestBody List<FlightStatus> events) {

        for (FlightStatus event : events) {
            flightProducer.sendFlightUpdate(event);
        }

        return events.size() + " flight events submitted to Kafka";
    }


    @GetMapping("/{flightId}/history")
    public List<FlightEventDocument> getHistory(
            @PathVariable String flightId) {

        return repository
                .findByFlightIdOrderByProcessedAtDesc(flightId);
    }

}