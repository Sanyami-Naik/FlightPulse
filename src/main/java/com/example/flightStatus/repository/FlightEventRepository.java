
package com.example.flightStatus.repository;

import com.example.flightStatus.entity.FlightEventDocument;
import org.springframework.data.mongodb.repository.MongoRepository;
import java.util.List;

public interface FlightEventRepository
        extends MongoRepository<FlightEventDocument, String> {


    List<FlightEventDocument>
    findByFlightIdOrderByProcessedAtDesc(String flightId);
}
