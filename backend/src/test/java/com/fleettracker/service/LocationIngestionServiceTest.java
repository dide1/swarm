package com.fleettracker.service;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fleettracker.dto.LocationUpdate;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.ValueOperations;
import org.springframework.data.redis.core.script.DefaultRedisScript;
import org.springframework.test.util.ReflectionTestUtils;

import java.util.List;

import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;

@ExtendWith(MockitoExtension.class)
class LocationIngestionServiceTest {

    @Mock private StringRedisTemplate redis;
    @Mock private DefaultRedisScript<Long> updateLocationScript;
    @Mock private ValueOperations<String, String> valueOps;

    private LocationIngestionService service;

    @BeforeEach
    void setUp() {
        service = new LocationIngestionService(
                redis, updateLocationScript, new ObjectMapper(), new SimpleMeterRegistry());
        ReflectionTestUtils.setField(service, "presenceTtlSeconds", 10);
    }

    @Test
    void freshUpdate_appliesLocationAndPublishesPosition() {
        when(redis.execute(any(), anyList(), any(), any(), any(), any(), any())).thenReturn(1L);
        when(redis.opsForValue()).thenReturn(valueOps);
        when(valueOps.get(anyString())).thenReturn("AVAILABLE");

        service.processBatch(List.of(update("unit-1", 40.71, -74.0, System.currentTimeMillis())));

        verify(redis).execute(any(), anyList(), any(), any(), any(), any(), any());
        verify(redis).convertAndSend(eq("fleet:positions"), anyString());
    }

    @Test
    void staleUpdate_isDroppedAndNotPublished() {
        when(redis.execute(any(), anyList(), any(), any(), any(), any(), any())).thenReturn(0L);

        service.processBatch(List.of(update("unit-1", 40.71, -74.0, System.currentTimeMillis())));

        verify(redis).execute(any(), anyList(), any(), any(), any(), any(), any());
        verify(redis, never()).convertAndSend(anyString(), anyString());
    }

    @Test
    void emptyBatch_makesNoRedisCall() {
        service.processBatch(List.of());
        verify(redis, never()).execute(any(), anyList(), any(), any(), any(), any(), any());
        verify(redis, never()).convertAndSend(anyString(), anyString());
    }

    @Test
    void multipleFreshUpdates_eachAppliedAndPublished() {
        when(redis.execute(any(), anyList(), any(), any(), any(), any(), any())).thenReturn(1L);
        when(redis.opsForValue()).thenReturn(valueOps);
        when(valueOps.get(anyString())).thenReturn("AVAILABLE");

        List<LocationUpdate> batch = List.of(
                update("unit-1", 40.71, -74.0, System.currentTimeMillis()),
                update("unit-2", 40.72, -74.1, System.currentTimeMillis()),
                update("unit-3", 40.73, -74.2, System.currentTimeMillis()));
        service.processBatch(batch);

        verify(redis, times(3)).execute(any(), anyList(), any(), any(), any(), any(), any());
        verify(redis, times(3)).convertAndSend(eq("fleet:positions"), anyString());
    }

    @Test
    void mixedFreshAndStale_onlyFreshOnesPublished() {
        // unit-1 fresh, unit-2 stale, unit-3 fresh
        when(redis.execute(any(), anyList(), any(), any(), any(), any(), any()))
                .thenReturn(1L)
                .thenReturn(0L)
                .thenReturn(1L);
        when(redis.opsForValue()).thenReturn(valueOps);
        when(valueOps.get(anyString())).thenReturn("AVAILABLE");

        service.processBatch(List.of(
                update("unit-1", 40.71, -74.0, System.currentTimeMillis()),
                update("unit-2", 40.72, -74.1, System.currentTimeMillis()),
                update("unit-3", 40.73, -74.2, System.currentTimeMillis())));

        verify(redis, times(3)).execute(any(), anyList(), any(), any(), any(), any(), any());
        verify(redis, times(2)).convertAndSend(eq("fleet:positions"), anyString());
    }

    @Test
    void publishPosition_includesUnitStateInBroadcast() {
        when(redis.execute(any(), anyList(), any(), any(), any(), any(), any())).thenReturn(1L);
        when(redis.opsForValue()).thenReturn(valueOps);
        when(valueOps.get("unit:state:unit-1")).thenReturn("ASSIGNED");

        service.processBatch(List.of(update("unit-1", 40.71, -74.0, 1000L)));

        verify(redis).convertAndSend(eq("fleet:positions"), contains("ASSIGNED"));
    }

    private static LocationUpdate update(String unitId, double lat, double lon, long ts) {
        return new LocationUpdate(unitId, lat, lon, ts);
    }
}
