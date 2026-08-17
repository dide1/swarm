package com.fleettracker.controller;

import com.fleettracker.dto.DispatchRequest;
import com.fleettracker.service.DispatchService;
import lombok.extern.slf4j.Slf4j;
import org.springframework.messaging.handler.annotation.MessageMapping;
import org.springframework.stereotype.Controller;

/**
 * Handles dispatch requests arriving via STOMP WebSocket.
 *
 * Rider sends to "/app/dispatch"; the response travels back asynchronously
 * through the Redis pub/sub pipeline → BroadcastService → /topic/assignments/{riderId}.
 * This decouples the WebSocket session from the blocking Redis/Postgres work.
 */
@Controller
@Slf4j
public class DispatchWsController {

    private final DispatchService dispatchService;

    public DispatchWsController(DispatchService dispatchService) {
        this.dispatchService = dispatchService;
    }

    @MessageMapping("/dispatch")
    public void handleDispatch(DispatchRequest request) {
        log.info("WebSocket dispatch request: rider={}", request.getRiderId());
        dispatchService.dispatch(request);
    }
}
