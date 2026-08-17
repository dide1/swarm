package com.fleettracker.kafka;

import com.fleettracker.dto.LocationUpdate;
import com.fleettracker.service.LocationIngestionService;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

import java.util.List;
import java.util.Objects;
import java.util.stream.Collectors;

/**
 * Kafka batch consumer for the "location-updates" topic.
 *
 * Spring Kafka's batch listener delivers a full poll batch to this method.
 * The concurrency setting on the container factory creates multiple threads,
 * each consuming one or more partitions in parallel.
 */
@Component
@Slf4j
public class LocationUpdateConsumer {

    private final LocationIngestionService ingestionService;

    public LocationUpdateConsumer(LocationIngestionService ingestionService) {
        this.ingestionService = ingestionService;
    }

    @KafkaListener(topics = "location-updates", groupId = "fleet-tracker")
    public void consume(List<ConsumerRecord<String, LocationUpdate>> records) {
        if (records.isEmpty()) return;

        List<LocationUpdate> updates = records.stream()
                .map(ConsumerRecord::value)
                .filter(Objects::nonNull)
                .collect(Collectors.toList());

        ingestionService.processBatch(updates);

        if (log.isDebugEnabled()) {
            log.debug("Consumed batch of {} location updates", records.size());
        }
    }
}
