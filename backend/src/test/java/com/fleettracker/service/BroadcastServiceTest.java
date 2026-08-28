package com.fleettracker.service;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fleettracker.dto.DispatchResponse;
import com.fleettracker.dto.PositionBroadcast;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.data.redis.connection.Message;
import org.springframework.data.redis.listener.RedisMessageListenerContainer;
import org.springframework.messaging.simp.SimpMessagingTemplate;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.*;

@ExtendWith(MockitoExtension.class)
class BroadcastServiceTest {

    @Mock private SimpMessagingTemplate stomp;
    @Mock private RedisMessageListenerContainer listenerContainer;

    private BroadcastService service;
    private final ObjectMapper objectMapper = new ObjectMapper();

    @BeforeEach
    void setUp() {
        service = new BroadcastService(stomp, objectMapper, listenerContainer);
    }

    @Test
    void positionChannel_broadcastsToAllRiders() throws Exception {
        PositionBroadcast pb = PositionBroadcast.builder()
                .unitId("unit-1").lat(40.71).lon(-74.0).timestamp(1_000L).state("AVAILABLE")
                .build();

        service.onMessage(msg("fleet:positions", objectMapper.writeValueAsString(pb)), null);

        ArgumentCaptor<PositionBroadcast> captor = ArgumentCaptor.forClass(PositionBroadcast.class);
        verify(stomp).convertAndSend(eq("/topic/positions"), captor.capture());
        assertThat(captor.getValue().getUnitId()).isEqualTo("unit-1");
        assertThat(captor.getValue().getState()).isEqualTo("AVAILABLE");
    }

    @Test
    void assignmentChannel_routesToSpecificRiderOnly() throws Exception {
        DispatchResponse resp = DispatchResponse.builder()
                .status("ASSIGNED").riderId("rider-42").unitId("unit-1")
                .assignedAt(2_000L).build();

        service.onMessage(
                msg("fleet:assignment:rider-42", objectMapper.writeValueAsString(resp)), null);

        ArgumentCaptor<DispatchResponse> captor = ArgumentCaptor.forClass(DispatchResponse.class);
        verify(stomp).convertAndSend(eq("/topic/assignments/rider-42"), captor.capture());
        assertThat(captor.getValue().getStatus()).isEqualTo("ASSIGNED");
        assertThat(captor.getValue().getRiderId()).isEqualTo("rider-42");
        verifyNoMoreInteractions(stomp);
    }

    @Test
    void malformedJson_doesNotThrowOrForwardToStomp() {
        service.onMessage(msg("fleet:positions", "{not valid json!!!}"), null);
        verifyNoInteractions(stomp);
    }

    @Test
    void unknownSubChannel_isIgnoredWithoutSend() throws Exception {
        service.onMessage(msg("fleet:metrics", "{\"foo\":1}"), null);
        verifyNoInteractions(stomp);
    }

    @Test
    void assignmentChannel_extractsRiderIdFromChannelName() throws Exception {
        DispatchResponse resp = DispatchResponse.builder()
                .status("NO_UNITS_AVAILABLE").riderId("rider-007").build();

        service.onMessage(
                msg("fleet:assignment:rider-007", objectMapper.writeValueAsString(resp)), null);

        verify(stomp).convertAndSend(eq("/topic/assignments/rider-007"), any(DispatchResponse.class));
    }

    private Message msg(String channel, String body) {
        Message m = mock(Message.class);
        when(m.getChannel()).thenReturn(channel.getBytes());
        when(m.getBody()).thenReturn(body.getBytes());
        return m;
    }
}
