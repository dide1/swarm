package com.fleettracker.dto;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.util.UUID;

@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class DispatchResponse {
    /** "ASSIGNED" or "NO_UNITS_AVAILABLE" */
    private String status;
    private UUID   tripId;
    private String unitId;
    private String riderId;
    private long   assignedAt;   // epoch millis; 0 when no unit available
}
