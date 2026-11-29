package com.example.flightStatus.service;

import com.example.flightStatus.entity.FlightStatus;
import org.springframework.stereotype.Service;

@Service
public class FlightService {

    public void processFlight(FlightStatus event) {
        System.out.println("Processing flight: " + event.flightId());
        System.out.println("Status: " + event.status());
    }
}