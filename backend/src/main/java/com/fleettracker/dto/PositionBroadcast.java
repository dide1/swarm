package com.fleettracker.dto;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

/** Pushed to WebSocket subscribers on /topic/positions for every GPS update. */
@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class PositionBroadcast {
    private String unitId;
    private double lat;
    private double lon;
    private long   timestamp;
    private String state;   // AVAILABLE | ASSIGNED | OFFLINE
}
