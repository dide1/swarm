package com.fleettracker.service;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fleettracker.dto.DispatchRequest;
import com.fleettracker.dto.DispatchResponse;
import com.fleettracker.model.Assignment;
import com.fleettracker.model.Trip;
import com.fleettracker.model.TripStatus;
import com.fleettracker.repository.AssignmentRepository;
import com.fleettracker.repository.TripRepository;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.data.geo.Circle;
import org.springframework.data.geo.Distance;
import org.springframework.data.geo.GeoResult;
import org.springframework.data.geo.GeoResults;
import org.springframework.data.geo.Metrics;
import org.springframework.data.geo.Point;
import org.springframework.data.redis.connection.RedisGeoCommands;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.time.Instant;
import java.util.Comparator;
import java.util.List;
import java.util.stream.Collectors;
import java.util.stream.StreamSupport;

/**
 * Core dispatch logic.
 *
 * Flow:
 *   1. GEOSEARCH for the N nearest units within radius R
 *   2. For each candidate (sorted by distance), run the atomic-claim Lua script.
 *      The script is an indivisible check-and-set: it only flips AVAILABLE→ASSIGNED
 *      when both the state key equals AVAILABLE *and* the presence key still exists.
 *      Two concurrent callers can never both receive a return value of 1 for the
 *      same unit — one of them will see the state already changed.
 *   3. On successful claim, persist a Trip + Assignment row in Postgres.
 *      If persistence fails, the unit is released back to AVAILABLE (compensation).
 *   4. Publish the assignment to a Redis pub/sub channel so BroadcastService can
 *      push it to the rider's WebSocket on whichever backend they're connected to.
 */
@Service
@Slf4j
public class DispatchService {

    private static final String GEO_KEY             = "units:geo";
    private static final String ASSIGNMENT_CHANNEL  = "fleet:assignment:";

    @Value("${fleet.dispatch.search-radius-km:5.0}")
    private double searchRadiusKm;

    @Value("${fleet.dispatch.max-candidates:10}")
    private int maxCandidates;

    @Value("${server.instance-id:backend-1}")
    private String instanceId;

    private final StringRedisTemplate       redis;
    private final DefaultRedisScript<Long>  atomicClaimScript;
    private final TripRepository            tripRepository;
    private final AssignmentRepository      assignmentRepository;
    private final PresenceService           presenceService;
    private final ObjectMapper              objectMapper;
    private final Timer                     dispatchTimer;
    private final Counter                   successCounter;
    private final Counter                   noUnitsCounter;

    public DispatchService(StringRedisTemplate redis,
                           DefaultRedisScript<Long> atomicClaimScript,
                           TripRepository tripRepository,
                           AssignmentRepository assignmentRepository,
                           PresenceService presenceService,
                           ObjectMapper objectMapper,
                           MeterRegistry meterRegistry) {
        this.redis              = redis;
        this.atomicClaimScript  = atomicClaimScript;
        this.tripRepository     = tripRepository;
        this.assignmentRepository = assignmentRepository;
        this.presenceService    = presenceService;
        this.objectMapper       = objectMapper;
        this.dispatchTimer      = Timer.builder("fleet.dispatch.latency")
                .description("End-to-end dispatch latency (request to assignment published)")
                .publishPercentileHistogram(true)
                .register(meterRegistry);
        this.successCounter     = Counter.builder("fleet.dispatch.success").register(meterRegistry);
        this.noUnitsCounter     = Counter.builder("fleet.dispatch.no_units").register(meterRegistry);
    }

    @Transactional
    public DispatchResponse dispatch(DispatchRequest request) {
        return dispatchTimer.record(() -> doDispatch(request));
    }

    private DispatchResponse doDispatch(DispatchRequest request) {
        // 1. Nearest-unit GEO search via GEORADIUS
        double radiusKm = request.getRadiusKm() > 0 ? request.getRadiusKm() : searchRadiusKm;
        Circle searchArea = new Circle(
                new Point(request.getLon(), request.getLat()),
                new Distance(radiusKm, Metrics.KILOMETERS));

        GeoResults<RedisGeoCommands.GeoLocation<String>> geoResults =
                redis.opsForGeo().radius(GEO_KEY, searchArea);

        if (geoResults == null) {
            return noUnits(request.getRiderId());
        }

        // Sort by distance ascending, take top N candidates
        List<GeoResult<RedisGeoCommands.GeoLocation<String>>> candidates =
                StreamSupport.stream(geoResults.spliterator(), false)
                        .sorted(Comparator.comparingDouble(r -> r.getDistance().getValue()))
                        .limit(maxCandidates)
                        .collect(Collectors.toList());

        // 2. Attempt atomic claim on each candidate, nearest first
        for (GeoResult<RedisGeoCommands.GeoLocation<String>> result : candidates) {
            String unitId = result.getContent().getName();

            if (tryClaim(unitId)) {
                // 3. Persist; compensate on failure
                try {
                    Trip trip = persistTrip(request, unitId);
                    persistAssignment(trip);
                    publishAssignment(request.getRiderId(), trip);
                    successCounter.increment();
                    log.info("Dispatched unit={} to rider={} trip={} instance={}",
                            unitId, request.getRiderId(), trip.getId(), instanceId);
                    return DispatchResponse.builder()
                            .status("ASSIGNED")
                            .tripId(trip.getId())
                            .unitId(unitId)
                            .riderId(request.getRiderId())
                            .assignedAt(trip.getAssignedAt().toEpochMilli())
                            .build();
                } catch (Exception e) {
                    log.error("Postgres write failed for unit={}, releasing claim", unitId, e);
                    presenceService.releaseToAvailable(unitId);
                }
            }
        }

        noUnitsCounter.increment();
        DispatchResponse noUnitsResp = noUnits(request.getRiderId());
        publishAssignment(request.getRiderId(), noUnitsResp);
        return noUnitsResp;
    }

    /** Atomic Redis check-and-set via Lua script. Returns true iff this caller won the race. */
    private boolean tryClaim(String unitId) {
        Long result = redis.execute(
                atomicClaimScript,
                List.of("unit:state:" + unitId, "presence:" + unitId),
                "ASSIGNED");
        return result != null && result == 1L;
    }

    private Trip persistTrip(DispatchRequest request, String unitId) {
        long reqAt = request.getRequestedAt() > 0
                ? request.getRequestedAt() : Instant.now().toEpochMilli();
        Trip trip = Trip.builder()
                .riderId(request.getRiderId())
                .unitId(unitId)
                .status(TripStatus.ASSIGNED)
                .requestedAt(Instant.ofEpochMilli(reqAt))
                .assignedAt(Instant.now())
                .build();
        return tripRepository.save(trip);
    }

    private void persistAssignment(Trip trip) {
        assignmentRepository.save(Assignment.builder()
                .tripId(trip.getId())
                .unitId(trip.getUnitId())
                .assignedAt(trip.getAssignedAt())
                .assignedByInstance(instanceId)
                .build());
    }

    private void publishAssignment(String riderId, Trip trip) {
        publishAssignment(riderId, DispatchResponse.builder()
                .status("ASSIGNED")
                .tripId(trip.getId())
                .unitId(trip.getUnitId())
                .riderId(riderId)
                .assignedAt(trip.getAssignedAt().toEpochMilli())
                .build());
    }

    private void publishAssignment(String riderId, DispatchResponse response) {
        try {
            redis.convertAndSend(
                    ASSIGNMENT_CHANNEL + riderId,
                    objectMapper.writeValueAsString(response));
        } catch (Exception e) {
            log.error("Failed to publish response for rider {}", riderId, e);
        }
    }

    private static DispatchResponse noUnits(String riderId) {
        return DispatchResponse.builder()
                .status("NO_UNITS_AVAILABLE")
                .riderId(riderId)
                .build();
    }
}
