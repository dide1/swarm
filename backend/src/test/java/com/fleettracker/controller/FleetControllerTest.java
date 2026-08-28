package com.fleettracker.controller;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fleettracker.dto.DispatchRequest;
import com.fleettracker.dto.DispatchResponse;
import com.fleettracker.service.DispatchService;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.AutoConfigureMockMvc;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.mock.mockito.MockBean;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.http.MediaType;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.test.web.servlet.MockMvc;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.utility.DockerImageName;

import static org.hamcrest.Matchers.*;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.when;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.*;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.*;

/**
 * Integration tests for the REST API layer.
 *
 * DispatchService is mocked — this test focuses on HTTP contract (parsing, routing,
 * response shape) and the unit CRUD flow through the real repository + Redis.
 */
@SpringBootTest(properties = {
        "spring.kafka.bootstrap-servers=localhost:9999",
        "spring.kafka.listener.auto-startup=false"
})
@AutoConfigureMockMvc
@Testcontainers
class FleetControllerTest {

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

    @Autowired MockMvc mvc;
    @Autowired ObjectMapper objectMapper;
    @Autowired StringRedisTemplate redisTemplate;
    @MockBean  DispatchService dispatchService;

    @BeforeEach
    void cleanRedis() {
        // Clear test-specific Redis keys between tests
        redisTemplate.delete("unit:state:ctrl-test-unit");
        redisTemplate.delete("presence:ctrl-test-unit");
    }

    // ── Health ────────────────────────────────────────────────────────────────

    @Test
    void health_returnsUp() throws Exception {
        mvc.perform(get("/api/health"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.status").value("UP"));
    }

    // ── Unit registration ────────────────────────────────────────────────────

    @Test
    void registerUnit_createsUnitAndReturns200() throws Exception {
        String body = """
                {"id": "ctrl-test-unit"}
                """;

        mvc.perform(post("/api/units")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(body))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.id").value("ctrl-test-unit"))
                .andExpect(jsonPath("$.status").value("AVAILABLE"));
    }

    @Test
    void registerUnit_setsAvailableStateInRedis() throws Exception {
        String body = """
                {"id": "ctrl-test-unit"}
                """;

        mvc.perform(post("/api/units")
                .contentType(MediaType.APPLICATION_JSON)
                .content(body));

        String state = redisTemplate.opsForValue().get("unit:state:ctrl-test-unit");
        org.assertj.core.api.Assertions.assertThat(state).isEqualTo("AVAILABLE");
    }

    // ── Unit listing ─────────────────────────────────────────────────────────

    @Test
    void listUnits_returnsArray() throws Exception {
        // Register one unit first
        mvc.perform(post("/api/units")
                .contentType(MediaType.APPLICATION_JSON)
                .content("{\"id\":\"ctrl-test-unit\"}"));

        mvc.perform(get("/api/units"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$").isArray())
                .andExpect(jsonPath("$[*].id", hasItem("ctrl-test-unit")));
    }

    // ── Unit status ───────────────────────────────────────────────────────────

    @Test
    void getUnitStatus_returnsStateAndPresence() throws Exception {
        // Register unit (sets state key but NOT presence key)
        mvc.perform(post("/api/units")
                .contentType(MediaType.APPLICATION_JSON)
                .content("{\"id\":\"ctrl-test-unit\"}"));

        mvc.perform(get("/api/units/ctrl-test-unit"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.unitId").value("ctrl-test-unit"))
                .andExpect(jsonPath("$.state").value("AVAILABLE"))
                .andExpect(jsonPath("$.present").value(false));
    }

    @Test
    void getUnitStatus_presentTrueAfterPresenceRefresh() throws Exception {
        mvc.perform(post("/api/units")
                .contentType(MediaType.APPLICATION_JSON)
                .content("{\"id\":\"ctrl-test-unit\"}"));

        // Manually set presence key (what GPS updates would do)
        redisTemplate.opsForValue().set("presence:ctrl-test-unit", "ONLINE");

        mvc.perform(get("/api/units/ctrl-test-unit"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.present").value(true));
    }

    // ── Dispatch ──────────────────────────────────────────────────────────────

    @Test
    void dispatch_delegatesToServiceAndReturnsResponse() throws Exception {
        when(dispatchService.dispatch(any(DispatchRequest.class)))
                .thenReturn(DispatchResponse.builder()
                        .status("NO_UNITS_AVAILABLE")
                        .riderId("rider-99")
                        .build());

        String body = """
                {
                  "riderId": "rider-99",
                  "lat": 40.7128,
                  "lon": -74.006,
                  "radiusKm": 5.0,
                  "requestedAt": 0
                }
                """;

        mvc.perform(post("/api/dispatch")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(body))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.status").value("NO_UNITS_AVAILABLE"))
                .andExpect(jsonPath("$.riderId").value("rider-99"));
    }

    @Test
    void dispatch_assignedResponse_includesTripAndUnitId() throws Exception {
        when(dispatchService.dispatch(any(DispatchRequest.class)))
                .thenReturn(DispatchResponse.builder()
                        .status("ASSIGNED")
                        .riderId("rider-1")
                        .unitId("unit-42")
                        .tripId(java.util.UUID.randomUUID())
                        .assignedAt(System.currentTimeMillis())
                        .build());

        String body = """
                {"riderId":"rider-1","lat":40.71,"lon":-74.0,"radiusKm":2.0,"requestedAt":0}
                """;

        mvc.perform(post("/api/dispatch")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(body))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.status").value("ASSIGNED"))
                .andExpect(jsonPath("$.unitId").value("unit-42"))
                .andExpect(jsonPath("$.tripId").exists())
                .andExpect(jsonPath("$.assignedAt").isNumber());
    }
}
