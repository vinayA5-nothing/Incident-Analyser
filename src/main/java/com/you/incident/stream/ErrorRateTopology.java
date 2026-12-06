package com.you.incident.stream;

import com.you.incident.model.LogEvent;
import com.you.incident.model.WindowMetrics;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.common.serialization.Deserializer;
import org.apache.kafka.common.serialization.Serde;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.common.serialization.Serializer;
import org.apache.kafka.streams.KeyValue;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.kstream.Consumed;
import org.apache.kafka.streams.kstream.Grouped;
import org.apache.kafka.streams.kstream.KStream;
import org.apache.kafka.streams.kstream.Materialized;
import org.apache.kafka.streams.kstream.Produced;
import org.apache.kafka.streams.kstream.Suppressed;
import org.apache.kafka.streams.kstream.TimeWindows;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.annotation.EnableKafkaStreams;
import org.springframework.kafka.config.TopicBuilder;
import tools.jackson.databind.ObjectMapper;

import java.time.Duration;

@Configuration
@EnableKafkaStreams
public class ErrorRateTopology {

    static final String INPUT = "service-logs";
    static final String INVALID = "service-logs-dlt";
    static final String OUTPUT = "metrics-1m";

    private static final Logger log = LoggerFactory.getLogger(ErrorRateTopology.class);

    // Must be declared before COUNTS_SERDE, because static fields initialize in order.
    private static final ObjectMapper MAPPER = new ObjectMapper();

    // Running totals for one service in one window.
    record Counts(long total, long errors) {}

    // Kafka Streams needs a serde for any value it stores or suppresses.
    private static final Serde<Counts> COUNTS_SERDE = Serdes.serdeFrom(
            (Serializer<Counts>) (topic, data) -> MAPPER.writeValueAsBytes(data),
            (Deserializer<Counts>) (topic, bytes) -> MAPPER.readValue(bytes, Counts.class));

    @Bean
    public NewTopic metricsTopic() {
        return TopicBuilder.name(OUTPUT).partitions(3).replicas(1).build();
    }

    @Bean
    public NewTopic invalidLogsTopic() {
        return TopicBuilder.name(INVALID).partitions(3).replicas(1).build();
    }

    @Bean
    public KStream<String, String> errorRatePipeline(StreamsBuilder builder) {
        KStream<String, String> raw = builder.stream(INPUT, Consumed.with(Serdes.String(), Serdes.String()));

        // Malformed events go to a separate topic instead of stopping the stream.
        raw.filter((key, json) -> !isValid(json))
           .peek((key, json) -> log.warn("Malformed log event routed to {}", INVALID))
           .to(INVALID, Produced.with(Serdes.String(), Serdes.String()));

        KStream<String, String> logs = raw.filter((key, json) -> isValid(json));

        TimeWindows oneMinute = TimeWindows.ofSizeWithNoGrace(Duration.ofMinutes(1));

        // Count events and errors together in one aggregate per service and window.
        // Suppress then emits each window once, when it closes.
        KStream<String, String> metrics = logs
                .groupByKey(Grouped.with(Serdes.String(), Serdes.String()))
                .windowedBy(oneMinute)
                .aggregate(
                        () -> new Counts(0L, 0L),
                        (service, json, agg) -> new Counts(
                                agg.total() + 1,
                                agg.errors() + (isError(json) ? 1 : 0)),
                        Materialized.with(Serdes.String(), COUNTS_SERDE))
                .suppress(Suppressed.untilWindowCloses(Suppressed.BufferConfig.unbounded()))
                .toStream()
                .map((windowed, counts) -> {
                    double rate = counts.total() == 0 ? 0.0 : (double) counts.errors() / counts.total();
                    WindowMetrics m = new WindowMetrics(
                            windowed.key(),
                            windowed.window().startTime(),
                            windowed.window().endTime(),
                            counts.total(),
                            counts.errors(),
                            rate);
                    return KeyValue.pair(windowed.key(), MAPPER.writeValueAsString(m));
                });

        metrics.to(OUTPUT, Produced.with(Serdes.String(), Serdes.String()));
        return metrics;
    }

    private static boolean isValid(String json) {
        try {
            MAPPER.readValue(json, LogEvent.class);
            return true;
        } catch (RuntimeException e) {
            return false;
        }
    }

    private static boolean isError(String json) {
        return MAPPER.readValue(json, LogEvent.class).level().equals("ERROR");
    }
}