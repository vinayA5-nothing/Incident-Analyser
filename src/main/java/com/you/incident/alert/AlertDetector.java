package com.you.incident.alert;

import com.you.incident.ai.Explanation;
import com.you.incident.ai.IncidentExplainer;
import com.you.incident.model.Alert;
import com.you.incident.model.WindowMetrics;
import org.apache.kafka.clients.admin.NewTopic;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.config.TopicBuilder;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;
import tools.jackson.databind.ObjectMapper;

@Component
public class AlertDetector {

    static final String ALERTS_TOPIC = "alerts";
    private static final Logger log = LoggerFactory.getLogger(AlertDetector.class);

    private final KafkaTemplate<String, String> kafka;
    private final ObjectMapper mapper;
    private final IncidentExplainer explainer;
    private final double threshold;
    private final long minEvents;

    public AlertDetector(KafkaTemplate<String, String> kafka,
                         ObjectMapper mapper,
                         IncidentExplainer explainer,
                         @Value("${alerts.error-rate-threshold}") double threshold,
                         @Value("${alerts.min-events}") long minEvents) {
        this.kafka = kafka;
        this.mapper = mapper;
        this.explainer = explainer;
        this.threshold = threshold;
        this.minEvents = minEvents;
    }

    @Bean
    public NewTopic alertsTopic() {
        return TopicBuilder.name(ALERTS_TOPIC).partitions(3).replicas(1).build();
    }

    @KafkaListener(topics = "metrics-1m", groupId = "alert-detector")
    public void onMetrics(String json) {
        WindowMetrics m = mapper.readValue(json, WindowMetrics.class);

        if (m.total() < minEvents || m.errorRate() < threshold) {
            return;
        }

        // The same window can be raised more than once while it fills up.
        // AlertStore enforces uniqueness in the database, so duplicates are safe here.
        Explanation e = explainer.explain(m);
        Alert alert = new Alert(m.service(), m.windowStart(), m.windowEnd(),
                m.total(), m.errors(), m.errorRate(),
                e.summary(), e.likelyCause(), e.suggestedAction());

        kafka.send(ALERTS_TOPIC, m.service(), mapper.writeValueAsString(alert));
        log.info("Alert raised for {} at {} ({} of {} events failed)",
                m.service(), m.windowStart(), m.errors(), m.total());
    }
}