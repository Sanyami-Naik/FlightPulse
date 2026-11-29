package com.example.flightStatus.entity;


import org.springframework.data.annotation.Id;
import org.springframework.data.mongodb.core.mapping.Document;
import java.time.Instant;

@Document(collection = "flight_events")
public record FlightEventDocument(
        @Id String id,
        String flightId,
        String airport,
        String status,
        int delayMinutes,
        Instant processedAt
) {}
