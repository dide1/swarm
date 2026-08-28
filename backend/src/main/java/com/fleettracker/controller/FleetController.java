package com.fleettracker.controller;

import com.fleettracker.dto.DispatchRequest;
import com.fleettracker.dto.DispatchResponse;
import com.fleettracker.model.Trip;
import com.fleettracker.model.Unit;
import com.fleettracker.model.UnitStatus;
import com.fleettracker.repository.UnitRepository;
import com.fleettracker.service.DispatchService;
import com.fleettracker.service.PresenceService;
import com.fleettracker.service.TripService;
import lombok.extern.slf4j.Slf4j;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.UUID;

/**
 * REST API for integration tests, the load generator, and ad-hoc inspection.
 *
 * POST /api/units              — register a unit (creates Postgres row + Redis state)
 * GET  /api/units              — list all units
 * GET  /api/units/{id}         — get unit Redis state + presence
 * POST /api/dispatch           — synchronous dispatch (returns result immediately)
 * GET  /api/trips/{id}         — get trip by ID
 * GET  /api/trips?riderId=     — list trips for a rider
 * POST /api/trips/{id}/complete — complete an ASSIGNED trip, release unit to AVAILABLE
 * POST /api/trips/{id}/cancel  — cancel an ASSIGNED trip, release unit to AVAILABLE
 * GET  /api/health             — simple liveness probe
 */
@RestController
@RequestMapping("/api")
@Slf4j
public class FleetController {

    private final UnitRepository  unitRepository;
    private final PresenceService presenceService;
    private final DispatchService dispatchService;
    private final TripService     tripService;

    public FleetController(UnitRepository unitRepository,
                           PresenceService presenceService,
                           DispatchService dispatchService,
                           TripService tripService) {
        this.unitRepository  = unitRepository;
        this.presenceService = presenceService;
        this.dispatchService = dispatchService;
        this.tripService     = tripService;
    }

    // ── Units ──────────────────────────────────────────────────────────────

    @PostMapping("/units")
    public ResponseEntity<Unit> registerUnit(@RequestBody Unit unit) {
        unit.setStatus(UnitStatus.AVAILABLE);
        unit.setCreatedAt(Instant.now());
        Unit saved = unitRepository.save(unit);
        presenceService.registerUnit(unit.getId());
        log.info("Registered unit {}", unit.getId());
        return ResponseEntity.ok(saved);
    }

    @GetMapping("/units")
    public ResponseEntity<List<Unit>> listUnits() {
        return ResponseEntity.ok(unitRepository.findAll());
    }

    @GetMapping("/units/{id}")
    public ResponseEntity<Map<String, Object>> getUnitStatus(@PathVariable String id) {
        String state   = presenceService.getState(id);
        boolean present = presenceService.isPresent(id);
        return ResponseEntity.ok(Map.of(
                "unitId",   id,
                "state",    state != null ? state : "UNKNOWN",
                "present",  present
        ));
    }

    // ── Dispatch ───────────────────────────────────────────────────────────

    @PostMapping("/dispatch")
    public ResponseEntity<DispatchResponse> dispatch(@RequestBody DispatchRequest request) {
        if (request.getRequestedAt() <= 0) {
            request.setRequestedAt(Instant.now().toEpochMilli());
        }
        DispatchResponse response = dispatchService.dispatch(request);
        return ResponseEntity.ok(response);
    }

    // ── Trips ──────────────────────────────────────────────────────────────

    @GetMapping("/trips/{id}")
    public ResponseEntity<Trip> getTrip(@PathVariable UUID id) {
        return ResponseEntity.ok(tripService.getTrip(id));
    }

    @GetMapping("/trips")
    public ResponseEntity<List<Trip>> getTripsByRider(@RequestParam String riderId) {
        return ResponseEntity.ok(tripService.getTripsByRider(riderId));
    }

    @PostMapping("/trips/{id}/complete")
    public ResponseEntity<Trip> completeTrip(@PathVariable UUID id) {
        return ResponseEntity.ok(tripService.complete(id));
    }

    @PostMapping("/trips/{id}/cancel")
    public ResponseEntity<Trip> cancelTrip(@PathVariable UUID id) {
        return ResponseEntity.ok(tripService.cancel(id));
    }

    // ── Health ─────────────────────────────────────────────────────────────

    @GetMapping("/health")
    public Map<String, String> health() {
        return Map.of("status", "UP");
    }
}
