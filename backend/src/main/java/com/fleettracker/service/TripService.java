package com.fleettracker.service;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fleettracker.dto.PositionBroadcast;
import com.fleettracker.model.Trip;
import com.fleettracker.model.TripStatus;
import com.fleettracker.repository.TripRepository;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import lombok.extern.slf4j.Slf4j;
import org.springframework.data.geo.Point;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.http.HttpStatus;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.web.server.ResponseStatusException;

import java.time.Instant;
import java.util.List;
import java.util.UUID;

@Service
@Slf4j
public class TripService {

    private static final String GEO_KEY        = "units:geo";
    private static final String PUBSUB_CHANNEL = "fleet:positions";

    private final TripRepository     tripRepository;
    private final PresenceService    presenceService;
    private final StringRedisTemplate redis;
    private final ObjectMapper       objectMapper;
    private final Counter            completedCounter;
    private final Counter            cancelledCounter;

    public TripService(TripRepository tripRepository,
                       PresenceService presenceService,
                       StringRedisTemplate redis,
                       ObjectMapper objectMapper,
                       MeterRegistry meterRegistry) {
        this.tripRepository   = tripRepository;
        this.presenceService  = presenceService;
        this.redis            = redis;
        this.objectMapper     = objectMapper;
        this.completedCounter = Counter.builder("fleet.trips.completed").register(meterRegistry);
        this.cancelledCounter = Counter.builder("fleet.trips.cancelled").register(meterRegistry);
    }

    public Trip getTrip(UUID tripId) {
        return tripRepository.findById(tripId)
                .orElseThrow(() -> new ResponseStatusException(HttpStatus.NOT_FOUND,
                        "Trip not found: " + tripId));
    }

    public List<Trip> getTripsByRider(String riderId) {
        return tripRepository.findByRiderId(riderId);
    }

    @Transactional
    public Trip complete(UUID tripId) {
        return closeTrip(tripId, TripStatus.COMPLETED);
    }

    @Transactional
    public Trip cancel(UUID tripId) {
        return closeTrip(tripId, TripStatus.CANCELLED);
    }

    private Trip closeTrip(UUID tripId, TripStatus targetStatus) {
        Trip trip = tripRepository.findById(tripId)
                .orElseThrow(() -> new ResponseStatusException(HttpStatus.NOT_FOUND,
                        "Trip not found: " + tripId));

        if (trip.getStatus() != TripStatus.ASSIGNED) {
            throw new ResponseStatusException(HttpStatus.CONFLICT,
                    "Trip " + tripId + " is " + trip.getStatus() + ", not ASSIGNED");
        }

        trip.setStatus(targetStatus);
        trip.setCompletedAt(Instant.now());
        tripRepository.save(trip);

        // Release unit back to AVAILABLE in Redis and notify WebSocket subscribers
        String unitId = trip.getUnitId();
        presenceService.releaseToAvailable(unitId);
        publishStateChange(unitId, "AVAILABLE");

        log.info("Trip {} → {} | unit={} released to AVAILABLE", tripId, targetStatus, unitId);

        if (targetStatus == TripStatus.COMPLETED) completedCounter.increment();
        else cancelledCounter.increment();

        return trip;
    }

    private void publishStateChange(String unitId, String newState) {
        try {
            List<Point> positions = redis.opsForGeo().position(GEO_KEY, unitId);
            double lon = 0, lat = 0;
            if (positions != null && !positions.isEmpty() && positions.get(0) != null) {
                Point p = positions.get(0);
                lon = p.getX();
                lat = p.getY();
            }
            PositionBroadcast broadcast = PositionBroadcast.builder()
                    .unitId(unitId)
                    .lat(lat)
                    .lon(lon)
                    .timestamp(Instant.now().toEpochMilli())
                    .state(newState)
                    .build();
            redis.convertAndSend(PUBSUB_CHANNEL, objectMapper.writeValueAsString(broadcast));
        } catch (Exception e) {
            log.warn("Failed to publish state-change for unit {}", unitId, e);
        }
    }
}
