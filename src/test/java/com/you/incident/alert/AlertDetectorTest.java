package com.you.incident.alert;

import com.you.incident.ai.FakeExplainer;
import org.junit.jupiter.api.Test;
import org.springframework.kafka.core.KafkaTemplate;
import tools.jackson.databind.ObjectMapper;

import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;

class AlertDetectorTest {

    private static String metrics(String service, long total, long errors, String windowStart) {
        double rate = total == 0 ? 0.0 : (double) errors / total;
        return """
            {"service":"%s","windowStart":"%s","windowEnd":"2026-12-06T10:01:00Z",
             "total":%d,"errors":%d,"errorRate":%s}
            """.formatted(service, windowStart, total, errors, rate);
    }

        @Test
    void forwardsRepeatedWindowsAndLetsTheStoreDeduplicate() {
        KafkaTemplate<String, String> kafka = mock(KafkaTemplate.class);
        AlertDetector detector = new AlertDetector(kafka, new ObjectMapper(), new FakeExplainer(), 0.10, 20);

        String json = metrics("payments", 50, 15, "2026-12-06T10:00:00Z");
        detector.onMetrics(json);
        detector.onMetrics(json);

        // The detector no longer deduplicates. The database unique constraint does.
        verify(kafka, times(2)).send(eq("alerts"), eq("payments"), anyString());
    }

    @Test
    void ignoresRatesBelowThreshold() {
        KafkaTemplate<String, String> kafka = mock(KafkaTemplate.class);
        AlertDetector detector = new AlertDetector(kafka, new ObjectMapper(), new FakeExplainer(), 0.10, 20);

        detector.onMetrics(metrics("orders", 50, 2, "2026-12-06T10:00:00Z"));

        verify(kafka, never()).send(anyString(), anyString(), anyString());
    }

    @Test
    void ignoresWindowsWithTooFewEvents() {
        KafkaTemplate<String, String> kafka = mock(KafkaTemplate.class);
        AlertDetector detector = new AlertDetector(kafka, new ObjectMapper(), new FakeExplainer(), 0.10, 20);

        // 50% error rate, but only 10 events, so below the minimum of 20.
        detector.onMetrics(metrics("auth", 10, 5, "2026-12-06T10:00:00Z"));

        verify(kafka, never()).send(anyString(), anyString(), anyString());
    }
}