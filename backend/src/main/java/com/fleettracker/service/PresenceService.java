package com.fleettracker.service;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Service;

import java.time.Duration;

/**
 * Manages unit presence (TTL key) and unit state (AVAILABLE / ASSIGNED / OFFLINE)
 * in Redis.  The presence key is the authoritative signal that a unit is alive;
 * its TTL is refreshed by every GPS update.
 */
@Service
public class PresenceService {

    private static final String STATE_KEY_PREFIX    = "unit:state:";
    private static final String PRESENCE_KEY_PREFIX = "presence:";

    @Value("${fleet.ingestion.presence-ttl-seconds:10}")
    private int presenceTtlSeconds;

    private final StringRedisTemplate redis;

    public PresenceService(StringRedisTemplate redis) {
        this.redis = redis;
    }

    public boolean isPresent(String unitId) {
        return Boolean.TRUE.equals(redis.hasKey(PRESENCE_KEY_PREFIX + unitId));
    }

    public void refresh(String unitId) {
        redis.opsForValue().set(
                PRESENCE_KEY_PREFIX + unitId, "ONLINE",
                Duration.ofSeconds(presenceTtlSeconds));
    }

    /** Register a new unit in Redis with AVAILABLE state (idempotent). */
    public void registerUnit(String unitId) {
        redis.opsForValue().setIfAbsent(STATE_KEY_PREFIX + unitId, "AVAILABLE");
    }

    public void setState(String unitId, String state) {
        redis.opsForValue().set(STATE_KEY_PREFIX + unitId, state);
    }

    public String getState(String unitId) {
        return redis.opsForValue().get(STATE_KEY_PREFIX + unitId);
    }

    /** Release a unit back to AVAILABLE (used to compensate a failed Postgres write). */
    public void releaseToAvailable(String unitId) {
        redis.opsForValue().set(STATE_KEY_PREFIX + unitId, "AVAILABLE");
    }
}
