package com.you.incident.simulator;

import com.you.incident.model.LogEvent;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import tools.jackson.databind.ObjectMapper;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;

import java.time.Instant;
import java.util.List;
import java.util.Random;

@ConditionalOnProperty(name = "simulator.enabled", havingValue = "true")
@Component
public class LogSimulator {

    static final String TOPIC = "service-logs";
    private static final List<String> SERVICES = List.of("payments", "orders", "auth", "inventory");

    private final KafkaTemplate<String, String> kafka;
    private final ObjectMapper mapper;
    private final Random random = new Random();
    private volatile long burstUntil = 0;

    public LogSimulator(KafkaTemplate<String, String> kafka, ObjectMapper mapper) {
        this.kafka = kafka;
        this.mapper = mapper;
    }

    /** Makes "payments" fail often for a while, so you can demo an anomaly on purpose. */
    public void triggerBurst(long durationMillis) {
        burstUntil = System.currentTimeMillis() + durationMillis;
    }

    @Scheduled(fixedRateString = "${simulator.rate-ms}")
    public void emit() {
        String service = SERVICES.get(random.nextInt(SERVICES.size()));
        boolean burst = service.equals("payments") && System.currentTimeMillis() < burstUntil;

        String level = random.nextDouble() < (burst ? 0.6 : 0.02) ? "ERROR" : "INFO";
        LogEvent event = new LogEvent(
                service,
                level,
                level.equals("ERROR") ? "upstream timeout" : "request completed",
                50 + random.nextInt(burst ? 2000 : 200),
                Instant.now());

        kafka.send(TOPIC, service, mapper.writeValueAsString(event));
    }
}