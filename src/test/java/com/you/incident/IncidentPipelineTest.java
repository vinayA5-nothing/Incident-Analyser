package com.you.incident;

import com.you.incident.model.LogEvent;
import com.you.incident.model.WindowMetrics;
import com.you.incident.store.AlertRepository;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.testcontainers.service.connection.ServiceConnection;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.kafka.ConfluentKafkaContainer;
import org.testcontainers.postgresql.PostgreSQLContainer;
import tools.jackson.databind.ObjectMapper;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

@SpringBootTest(properties = {
        "simulator.enabled=false",
        "spring.kafka.streams.application-id=incident-analyzer-test-${random.uuid}"
})
@Testcontainers
class IncidentPipelineTest {

    @Container
    @ServiceConnection
    static PostgreSQLContainer postgres = new PostgreSQLContainer("postgres:16");

    @Container
    static ConfluentKafkaContainer kafka = new ConfluentKafkaContainer("confluentinc/cp-kafka:7.7.1");

    @DynamicPropertySource
    static void kafkaProperties(DynamicPropertyRegistry registry) {
        registry.add("spring.kafka.bootstrap-servers", kafka::getBootstrapServers);
    }

    @Autowired
    private KafkaTemplate<String, String> kafkaTemplate;

    @Autowired
    private AlertRepository alertRepository;

    @Autowired
    private ObjectMapper mapper;

    @Test
    void highErrorRateStoresExactlyOneAlert() {
        Instant start = Instant.parse("2026-01-01T10:00:00Z");
        for (int i = 0; i < 30; i++) {
            send("payments", i < 20 ? "ERROR" : "INFO", start.plusSeconds(i));
        }
        // Kafka Streams closes a window only when it sees a later timestamp on the same key.
        // So this event uses the same service and falls one minute later.
        send("payments", "INFO", start.plusSeconds(120));

        await().atMost(Duration.ofSeconds(90)).untilAsserted(() ->
                assertThat(alertRepository.findTop50ByOrderByWindowStartDesc())
                        .filteredOn(a -> a.getService().equals("payments"))
                        .singleElement()
                        .satisfies(a -> {
                            assertThat(a.getWindowStart()).isEqualTo(start);
                            assertThat(a.getTotal()).isEqualTo(30);
                            assertThat(a.getErrors()).isEqualTo(20);
                        }));
    }

    @Test
    void lowErrorRateStoresNoAlert() {
        Instant start = Instant.parse("2026-01-01T11:00:00Z");
        for (int i = 0; i < 30; i++) {
            send("auth", i == 0 ? "ERROR" : "INFO", start.plusSeconds(i)); // 1 of 30 is about 3%
        }
        // A later event moves the stream time past the window, so the window closes.
        send("auth", "INFO", start.plusSeconds(120));

        // Positive check: the pipeline must produce this window with a low error rate.
        // Without this, the test would pass even if the pipeline never ran.
        WindowMetrics window = awaitMetrics("auth", start);
        assertThat(window.total()).isEqualTo(30);
        assertThat(window.errorRate()).isLessThan(0.10);

        // Negative check: no alert is stored for this window, observed over a short period.
        await().during(Duration.ofSeconds(5)).atMost(Duration.ofSeconds(15)).untilAsserted(() ->
                assertThat(alertRepository.findTop50ByOrderByWindowStartDesc())
                        .noneMatch(a -> a.getService().equals("auth") && a.getWindowStart().equals(start)));
    }

    @Test
    void malformedEventGoesToDeadLetterTopic() {
        kafkaTemplate.send("service-logs", "bad-event", "not json");

        Map<String, Object> props = Map.of(
                ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, kafka.getBootstrapServers(),
                ConsumerConfig.GROUP_ID_CONFIG, "dlt-check-" + UUID.randomUUID(),
                ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest",
                ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class,
                ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);

        List<String> seen = new ArrayList<>();
        try (KafkaConsumer<String, String> consumer = new KafkaConsumer<>(props)) {
            consumer.subscribe(List.of("service-logs-dlt"));
            await().atMost(Duration.ofSeconds(60)).untilAsserted(() -> {
                consumer.poll(Duration.ofMillis(500)).forEach(r -> seen.add(r.value()));
                assertThat(seen).contains("not json");
            });
        }
    }

    // Reads metrics-1m until the given service's window appears, and returns it.
    private WindowMetrics awaitMetrics(String service, Instant windowStart) {
        Map<String, Object> props = Map.of(
                ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, kafka.getBootstrapServers(),
                ConsumerConfig.GROUP_ID_CONFIG, "metrics-check-" + UUID.randomUUID(),
                ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest",
                ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class,
                ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);

        AtomicReference<WindowMetrics> found = new AtomicReference<>();
        try (KafkaConsumer<String, String> consumer = new KafkaConsumer<>(props)) {
            consumer.subscribe(List.of("metrics-1m"));
            await().atMost(Duration.ofSeconds(90)).untilAsserted(() -> {
                consumer.poll(Duration.ofMillis(500)).forEach(r -> {
                    WindowMetrics m = mapper.readValue(r.value(), WindowMetrics.class);
                    if (m.service().equals(service) && m.windowStart().equals(windowStart)) {
                        found.set(m);
                    }
                });
                assertThat(found.get()).isNotNull();
            });
        }
        return found.get();
    }

    private void send(String service, String level, Instant timestamp) {
        LogEvent event = new LogEvent(service, level, "test event", 120L, timestamp);
        kafkaTemplate.send(new ProducerRecord<>("service-logs", null, timestamp.toEpochMilli(), service,
                mapper.writeValueAsString(event)));
    }
}