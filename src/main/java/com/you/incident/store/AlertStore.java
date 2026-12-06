package com.you.incident.store;

import com.you.incident.model.Alert;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.ApplicationEventPublisher;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;
import tools.jackson.databind.ObjectMapper;

@Component
public class AlertStore {

    private static final Logger log = LoggerFactory.getLogger(AlertStore.class);

    private final AlertRepository repository;
    private final ObjectMapper mapper;
    private final ApplicationEventPublisher events;

    public AlertStore(AlertRepository repository, ObjectMapper mapper, ApplicationEventPublisher events) {
        this.repository = repository;
        this.mapper = mapper;
        this.events = events;
    }

    @KafkaListener(topics = "alerts", groupId = "alert-store")
    public void save(String json) {
        Alert alert = mapper.readValue(json, Alert.class);
        try {
            repository.save(AlertEntity.from(alert));
        } catch (DataIntegrityViolationException e) {
            // The unique constraint rejected a repeat of an alert already stored.
            log.debug("Skipping duplicate alert for {} at {}", alert.service(), alert.windowStart());
            return;
        }
        // Publish only after the save succeeds, so the dashboard never shows an unsaved alert.
        events.publishEvent(new AlertStoredEvent(alert));
    }
}