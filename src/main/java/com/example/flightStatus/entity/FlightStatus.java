package com.example.flightStatus.entity;

public record FlightStatus(
        String flightId,
        String airport,
        String status,
        int delayMinutes
) {}