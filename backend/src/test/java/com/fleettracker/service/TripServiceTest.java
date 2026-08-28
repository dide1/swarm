package com.fleettracker.service;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fleettracker.model.Trip;
import com.fleettracker.model.TripStatus;
import com.fleettracker.repository.TripRepository;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.mockito.junit.jupiter.MockitoSettings;
import org.mockito.quality.Strictness;
import org.springframework.data.geo.Point;
import org.springframework.data.redis.core.GeoOperations;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.http.HttpStatus;
import org.springframework.web.server.ResponseStatusException;

import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;

@ExtendWith(MockitoExtension.class)
@MockitoSettings(strictness = Strictness.LENIENT)
class TripServiceTest {

    @Mock TripRepository       tripRepository;
    @Mock PresenceService      presenceService;
    @Mock StringRedisTemplate  redis;
    @Mock GeoOperations<String, String> geoOps;

    TripService service;

    @BeforeEach
    void setUp() {
        when(redis.opsForGeo()).thenReturn(geoOps);
        when(geoOps.position(anyString(), anyString()))
                .thenReturn(List.of(new Point(-74.006, 40.7128)));
        service = new TripService(
                tripRepository, presenceService, redis,
                new ObjectMapper(), new SimpleMeterRegistry());
    }

    private Trip assignedTrip(String unitId) {
        return Trip.builder()
                .id(UUID.randomUUID())
                .riderId("rider-1")
                .unitId(unitId)
                .status(TripStatus.ASSIGNED)
                .requestedAt(Instant.now())
                .assignedAt(Instant.now())
                .build();
    }

    // ── complete ──────────────────────────────────────────────────────────

    @Test
    void complete_setsStatusAndReleasesUnit() {
        Trip trip = assignedTrip("unit-001");
        when(tripRepository.findById(trip.getId())).thenReturn(Optional.of(trip));
        when(tripRepository.save(any())).thenAnswer(inv -> inv.getArgument(0));

        Trip result = service.complete(trip.getId());

        assertThat(result.getStatus()).isEqualTo(TripStatus.COMPLETED);
        assertThat(result.getCompletedAt()).isNotNull();
        verify(presenceService).releaseToAvailable("unit-001");
    }

    @Test
    void complete_publishesStateChangeViaPubSub() throws Exception {
        Trip trip = assignedTrip("unit-002");
        when(tripRepository.findById(trip.getId())).thenReturn(Optional.of(trip));
        when(tripRepository.save(any())).thenAnswer(inv -> inv.getArgument(0));

        service.complete(trip.getId());

        verify(redis).convertAndSend(eq("fleet:positions"), contains("\"state\":\"AVAILABLE\""));
    }

    @Test
    void complete_returns404ForUnknownTrip() {
        UUID id = UUID.randomUUID();
        when(tripRepository.findById(id)).thenReturn(Optional.empty());

        assertThatThrownBy(() -> service.complete(id))
                .isInstanceOf(ResponseStatusException.class)
                .extracting(e -> ((ResponseStatusException) e).getStatusCode())
                .isEqualTo(HttpStatus.NOT_FOUND);
    }

    @Test
    void complete_returns409IfNotAssigned() {
        Trip trip = assignedTrip("unit-003");
        trip.setStatus(TripStatus.COMPLETED);
        when(tripRepository.findById(trip.getId())).thenReturn(Optional.of(trip));

        assertThatThrownBy(() -> service.complete(trip.getId()))
                .isInstanceOf(ResponseStatusException.class)
                .extracting(e -> ((ResponseStatusException) e).getStatusCode())
                .isEqualTo(HttpStatus.CONFLICT);
    }

    // ── cancel ────────────────────────────────────────────────────────────

    @Test
    void cancel_setsStatusAndReleasesUnit() {
        Trip trip = assignedTrip("unit-004");
        when(tripRepository.findById(trip.getId())).thenReturn(Optional.of(trip));
        when(tripRepository.save(any())).thenAnswer(inv -> inv.getArgument(0));

        Trip result = service.cancel(trip.getId());

        assertThat(result.getStatus()).isEqualTo(TripStatus.CANCELLED);
        assertThat(result.getCompletedAt()).isNotNull();
        verify(presenceService).releaseToAvailable("unit-004");
    }

    @Test
    void cancel_returns409IfAlreadyCancelled() {
        Trip trip = assignedTrip("unit-005");
        trip.setStatus(TripStatus.CANCELLED);
        when(tripRepository.findById(trip.getId())).thenReturn(Optional.of(trip));

        assertThatThrownBy(() -> service.cancel(trip.getId()))
                .isInstanceOf(ResponseStatusException.class)
                .extracting(e -> ((ResponseStatusException) e).getStatusCode())
                .isEqualTo(HttpStatus.CONFLICT);
    }

    // ── getTrip ───────────────────────────────────────────────────────────

    @Test
    void getTrip_returnsTrip() {
        Trip trip = assignedTrip("unit-006");
        when(tripRepository.findById(trip.getId())).thenReturn(Optional.of(trip));

        assertThat(service.getTrip(trip.getId())).isSameAs(trip);
    }

    @Test
    void getTrip_returns404ForUnknown() {
        UUID id = UUID.randomUUID();
        when(tripRepository.findById(id)).thenReturn(Optional.empty());

        assertThatThrownBy(() -> service.getTrip(id))
                .isInstanceOf(ResponseStatusException.class)
                .extracting(e -> ((ResponseStatusException) e).getStatusCode())
                .isEqualTo(HttpStatus.NOT_FOUND);
    }

    // ── getTripsByRider ───────────────────────────────────────────────────

    @Test
    void getTripsByRider_delegatesToRepository() {
        Trip t1 = assignedTrip("unit-007");
        Trip t2 = assignedTrip("unit-008");
        when(tripRepository.findByRiderId("rider-42")).thenReturn(List.of(t1, t2));

        List<Trip> result = service.getTripsByRider("rider-42");

        assertThat(result).containsExactly(t1, t2);
    }
}
