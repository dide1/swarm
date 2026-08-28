package com.fleettracker.service;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.mockito.junit.jupiter.MockitoSettings;
import org.mockito.quality.Strictness;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.ValueOperations;
import org.springframework.test.util.ReflectionTestUtils;

import java.time.Duration;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.*;

@ExtendWith(MockitoExtension.class)
@MockitoSettings(strictness = Strictness.LENIENT)
class PresenceServiceTest {

    @Mock private StringRedisTemplate redis;
    @Mock private ValueOperations<String, String> valueOps;

    private PresenceService service;

    @BeforeEach
    void setUp() {
        when(redis.opsForValue()).thenReturn(valueOps);
        service = new PresenceService(redis);
        ReflectionTestUtils.setField(service, "presenceTtlSeconds", 10);
    }

    @Test
    void registerUnit_setsAvailableStateIfAbsent() {
        service.registerUnit("unit-1");
        verify(valueOps).setIfAbsent("unit:state:unit-1", "AVAILABLE");
    }

    @Test
    void refresh_setsPresenceKeyWithConfiguredTtl() {
        service.refresh("unit-1");
        verify(valueOps).set("presence:unit-1", "ONLINE", Duration.ofSeconds(10));
    }

    @Test
    void isPresent_trueWhenPresenceKeyExists() {
        when(redis.hasKey("presence:unit-1")).thenReturn(true);
        assertThat(service.isPresent("unit-1")).isTrue();
    }

    @Test
    void isPresent_falseWhenPresenceKeyExpiredOrAbsent() {
        when(redis.hasKey("presence:unit-1")).thenReturn(null);
        assertThat(service.isPresent("unit-1")).isFalse();
    }

    @Test
    void getState_returnsValueFromRedis() {
        when(valueOps.get("unit:state:unit-1")).thenReturn("AVAILABLE");
        assertThat(service.getState("unit-1")).isEqualTo("AVAILABLE");
    }

    @Test
    void getState_returnsNullForUnregisteredUnit() {
        when(valueOps.get("unit:state:unit-99")).thenReturn(null);
        assertThat(service.getState("unit-99")).isNull();
    }

    @Test
    void setState_writesNewStateToRedis() {
        service.setState("unit-1", "ASSIGNED");
        verify(valueOps).set("unit:state:unit-1", "ASSIGNED");
    }

    @Test
    void releaseToAvailable_flipsStateBackToAvailable() {
        service.releaseToAvailable("unit-1");
        verify(valueOps).set("unit:state:unit-1", "AVAILABLE");
    }
}
