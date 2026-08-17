package com.fleettracker.dto;

import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;

@Data
@NoArgsConstructor
@AllArgsConstructor
public class DispatchRequest {
    private String riderId;
    private double lat;
    private double lon;
    private double radiusKm;
    private long requestedAt;   // epoch millis; set by client
}
