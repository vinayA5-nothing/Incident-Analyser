package com.you.incident.api;

import com.you.incident.store.AlertEntity;
import com.you.incident.store.AlertRepository;
import org.springframework.http.MediaType;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.servlet.mvc.method.annotation.SseEmitter;

import java.util.List;

@RestController
public class AlertController {

    private final AlertRepository repository;
    private final AlertBroadcaster broadcaster;

    public AlertController(AlertRepository repository, AlertBroadcaster broadcaster) {
        this.repository = repository;
        this.broadcaster = broadcaster;
    }

    @GetMapping("/alerts")
    public List<AlertEntity> recentAlerts() {
        return repository.findTop50ByOrderByWindowStartDesc();
    }

    @GetMapping(value = "/alerts/stream", produces = MediaType.TEXT_EVENT_STREAM_VALUE)
    public SseEmitter stream() {
        return broadcaster.subscribe();
    }
}