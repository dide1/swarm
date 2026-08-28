package com.fleettracker.service;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fleettracker.dto.LocationUpdate;
import com.fleettracker.dto.PositionBroadcast;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;
import org.springframework.stereotype.Service;

import java.util.List;

/**
 * Processes batches of location updates from Kafka.
 *
 * For each update it runs a Lua script that atomically:
 *   1. Checks if the timestamp is newer than the last seen (staleness guard)
 *   2. GEOADDs the new position
 *   3. Refreshes the presence TTL
 *   4. Records the new timestamp
 *
 * On success it publishes the position to the Redis "fleet:positions" channel,
 * which BroadcastService fans out to all connected WebSocket riders across all
 * backend instances.
 */
@Service
@Slf4j
public class LocationIngestionService {

    private static final String GEO_KEY        = "units:geo";
    private static final String PUBSUB_CHANNEL = "fleet:positions";

    @Value("${fleet.ingestion.presence-ttl-seconds:10}")
    private int presenceTtlSeconds;

    private final StringRedisTemplate        redis;
    private final DefaultRedisScript<Long>   updateLocationScript;
    private final ObjectMapper               objectMapper;
    private final Counter                    processedCounter;
    private final Counter                    staleCounter;
    private final Timer                      batchTimer;

    public LocationIngestionService(StringRedisTemplate redis,
                                    DefaultRedisScript<Long> updateLocationScript,
                                    ObjectMapper objectMapper,
                                    MeterRegistry meterRegistry) {
        this.redis                = redis;
        this.updateLocationScript = updateLocationScript;
        this.objectMapper         = objectMapper;
        this.processedCounter     = Counter.builder("fleet.ingestion.updates.processed")
                .description("GPS updates applied to Redis")
                .register(meterRegistry);
        this.staleCounter         = Counter.builder("fleet.ingestion.updates.stale")
                .description("GPS updates dropped as stale")
                .register(meterRegistry);
        this.batchTimer           = Timer.builder("fleet.ingestion.batch.duration")
                .description("Time to process one Kafka batch")
                .register(meterRegistry);
    }

    public void processBatch(List<LocationUpdate> updates) {
        batchTimer.record(() -> {
            for (LocationUpdate u : updates) {
                processOne(u);
            }
        });
    }

    private void processOne(LocationUpdate u) {
        String presenceKey = "presence:" + u.getUnitId();
        String tsKey       = "unit:last_ts:" + u.getUnitId();
        String stateKey    = "unit:state:" + u.getUnitId();

        List<String> keys = List.of(GEO_KEY, presenceKey, tsKey, stateKey);
        Long result = redis.execute(
                updateLocationScript,
                keys,
                String.valueOf(u.getLon()),
                String.valueOf(u.getLat()),
                u.getUnitId(),
                String.valueOf(u.getTimestamp()),
                String.valueOf(presenceTtlSeconds));

        if (result != null && result == 1L) {
            processedCounter.increment();
            publishPosition(u);
        } else {
            staleCounter.increment();
        }
    }

    private void publishPosition(LocationUpdate u) {
        try {
            String state   = redis.opsForValue().get("unit:state:" + u.getUnitId());
            PositionBroadcast broadcast = PositionBroadcast.builder()
                    .unitId(u.getUnitId())
                    .lat(u.getLat())
                    .lon(u.getLon())
                    .timestamp(u.getTimestamp())
                    .state(state != null ? state : "UNKNOWN")
                    .build();
            redis.convertAndSend(PUBSUB_CHANNEL, objectMapper.writeValueAsString(broadcast));
        } catch (Exception e) {
            log.warn("Failed to publish position for unit {}", u.getUnitId(), e);
        }
    }
}
