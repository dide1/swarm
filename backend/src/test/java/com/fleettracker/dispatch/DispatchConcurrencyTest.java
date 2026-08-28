package com.fleettracker.dispatch;

import com.fleettracker.dto.DispatchRequest;
import com.fleettracker.dto.DispatchResponse;
import com.fleettracker.model.Unit;
import com.fleettracker.model.UnitStatus;
import com.fleettracker.repository.UnitRepository;
import com.fleettracker.service.DispatchService;
import com.fleettracker.service.PresenceService;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.utility.DockerImageName;

import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Proves that the Lua atomic-claim guarantees exactly-one-winner under concurrent load.
 *
 * Test setup:
 *   - One unit positioned at a known coordinate
 *   - N threads simultaneously dispatch to the same area
 * Expected: exactly 1 thread receives ASSIGNED; all others receive NO_UNITS_AVAILABLE.
 *
 * Requires Docker to spin up Redis + Postgres via Testcontainers.
 */
@SpringBootTest(properties = {
        // Point at a non-existent broker; KafkaAdmin will warn but not fail (fail-fast=false)
        "spring.kafka.bootstrap-servers=localhost:9999",
        // Prevent listener containers from actually connecting
        "spring.kafka.listener.auto-startup=false"
})
@Testcontainers
class DispatchConcurrencyTest {

    @Container
    static PostgreSQLContainer<?> postgres = new PostgreSQLContainer<>("postgres:16-alpine")
            .withDatabaseName("fleettracker")
            .withUsername("fleettracker")
            .withPassword("fleettracker");

    @SuppressWarnings("resource")
    @Container
    static GenericContainer<?> redis = new GenericContainer<>(DockerImageName.parse("redis:7-alpine"))
            .withExposedPorts(6379);

    @DynamicPropertySource
    static void overrideProperties(DynamicPropertyRegistry registry) {
        registry.add("spring.datasource.url",      postgres::getJdbcUrl);
        registry.add("spring.datasource.username", postgres::getUsername);
        registry.add("spring.datasource.password", postgres::getPassword);
        registry.add("spring.data.redis.host",     redis::getHost);
        registry.add("spring.data.redis.port",     () -> redis.getMappedPort(6379));
    }

    @Autowired DispatchService     dispatchService;
    @Autowired PresenceService     presenceService;
    @Autowired StringRedisTemplate redisTemplate;
    @Autowired UnitRepository      unitRepository;

    private static final String UNIT_ID = "test-unit-concurrent";

    @BeforeEach
    void seedUnit() {
        // Reset Redis state
        redisTemplate.delete("unit:state:" + UNIT_ID);
        redisTemplate.delete("presence:" + UNIT_ID);
        redisTemplate.delete("unit:last_ts:" + UNIT_ID);

        // Seed Postgres (required by trips.unit_id FK)
        if (!unitRepository.existsById(UNIT_ID)) {
            unitRepository.save(Unit.builder()
                    .id(UNIT_ID)
                    .status(UnitStatus.AVAILABLE)
                    .build());
        }

        // Place unit at NYC coordinates in Redis GEO index
        redisTemplate.opsForGeo().add("units:geo",
                new org.springframework.data.redis.connection.RedisGeoCommands
                        .GeoLocation<>(UNIT_ID,
                        new org.springframework.data.geo.Point(-74.006, 40.7128)));

        presenceService.registerUnit(UNIT_ID);
        presenceService.refresh(UNIT_ID);
    }

    @Test
    void exactlyOneRiderWinsUnderConcurrentDispatch() throws Exception {
        int riderCount = 20;
        ExecutorService pool = Executors.newFixedThreadPool(riderCount);
        CountDownLatch startGun = new CountDownLatch(1);
        List<Future<DispatchResponse>> futures = new ArrayList<>();

        for (int i = 0; i < riderCount; i++) {
            final String riderId = "rider-" + i;
            futures.add(pool.submit(() -> {
                startGun.await();   // all threads start simultaneously
                return dispatchService.dispatch(new DispatchRequest(
                        riderId, 40.7128, -74.006, 1.0,
                        Instant.now().toEpochMilli()));
            }));
        }

        startGun.countDown();   // fire

        AtomicInteger assigned   = new AtomicInteger();
        AtomicInteger noUnits    = new AtomicInteger();

        for (Future<DispatchResponse> f : futures) {
            DispatchResponse resp = f.get(10, TimeUnit.SECONDS);
            if ("ASSIGNED".equals(resp.getStatus()))            assigned.incrementAndGet();
            else if ("NO_UNITS_AVAILABLE".equals(resp.getStatus())) noUnits.incrementAndGet();
        }

        pool.shutdown();

        assertThat(assigned.get())
                .as("Exactly one rider should win the unit")
                .isEqualTo(1);
        assertThat(noUnits.get())
                .as("All other riders should get NO_UNITS_AVAILABLE")
                .isEqualTo(riderCount - 1);

        // Unit must be ASSIGNED in Redis
        assertThat(presenceService.getState(UNIT_ID)).isEqualTo("ASSIGNED");
    }
}
