package com.fleettracker.service;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fleettracker.dto.DispatchResponse;
import com.fleettracker.dto.PositionBroadcast;
import jakarta.annotation.PostConstruct;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.data.redis.connection.Message;
import org.springframework.data.redis.connection.MessageListener;
import org.springframework.data.redis.listener.PatternTopic;
import org.springframework.data.redis.listener.RedisMessageListenerContainer;
import org.springframework.messaging.simp.SimpMessagingTemplate;
import org.springframework.stereotype.Service;

/**
 * Bridges Redis pub/sub → WebSocket STOMP.
 *
 * Subscribes to the "fleet:*" pattern on Redis, so it receives both:
 *   - "fleet:positions"         → broadcast to /topic/positions  (all connected riders)
 *   - "fleet:assignment:<id>"   → broadcast to /topic/assignments/<id> (the specific rider)
 *
 * Because all three backend instances subscribe to the same Redis channels, a rider
 * connected to backend-2 receives position updates produced by a unit that reported
 * its GPS to backend-1 (or through backend-3's Kafka consumer).
 */
@Service
@Slf4j
public class BroadcastService implements MessageListener {

    private static final String POSITION_CHANNEL    = "fleet:positions";
    private static final String ASSIGNMENT_PREFIX   = "fleet:assignment:";

    @Value("${server.instance-id:backend-1}")
    private String instanceId;

    private final SimpMessagingTemplate              stomp;
    private final ObjectMapper                       objectMapper;
    private final RedisMessageListenerContainer      listenerContainer;

    public BroadcastService(SimpMessagingTemplate stomp,
                            ObjectMapper objectMapper,
                            RedisMessageListenerContainer listenerContainer) {
        this.stomp             = stomp;
        this.objectMapper      = objectMapper;
        this.listenerContainer = listenerContainer;
    }

    @PostConstruct
    public void subscribe() {
        listenerContainer.addMessageListener(this, new PatternTopic("fleet:*"));
        log.info("[{}] Subscribed to Redis pub/sub pattern fleet:*", instanceId);
    }

    @Override
    public void onMessage(Message message, byte[] pattern) {
        String channel = new String(message.getChannel());
        String body    = new String(message.getBody());

        try {
            if (POSITION_CHANNEL.equals(channel)) {
                PositionBroadcast broadcast = objectMapper.readValue(body, PositionBroadcast.class);
                stomp.convertAndSend("/topic/positions", broadcast);

            } else if (channel.startsWith(ASSIGNMENT_PREFIX)) {
                String riderId = channel.substring(ASSIGNMENT_PREFIX.length());
                DispatchResponse response = objectMapper.readValue(body, DispatchResponse.class);
                // /topic/assignments/<riderId> — only the rider subscribed to this exact topic
                // receives it; other riders' clients don't subscribe to this destination
                stomp.convertAndSend("/topic/assignments/" + riderId, response);
            }
        } catch (Exception e) {
            log.warn("[{}] Failed to broadcast from channel {}", instanceId, channel, e);
        }
    }
}
