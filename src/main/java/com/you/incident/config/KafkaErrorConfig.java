package com.you.incident.config;

import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.listener.CommonErrorHandler;
import org.springframework.kafka.listener.DeadLetterPublishingRecoverer;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.util.backoff.ExponentialBackOff;

@Configuration
public class KafkaErrorConfig {

    // Spring Boot applies this handler to every @KafkaListener container.
    @Bean
    public CommonErrorHandler kafkaErrorHandler(KafkaTemplate<String, String> kafkaTemplate) {
        // Retry with increasing delays for up to 10 seconds, then send the record to
        // "<topic>-dlt".
        ExponentialBackOff backOff = new ExponentialBackOff(500L, 2.0);
        backOff.setMaxElapsedTime(10_000L);
        return new DefaultErrorHandler(new DeadLetterPublishingRecoverer(kafkaTemplate), backOff);
    }

    @Bean
    public NewTopic metricsDeadLetterTopic() {
        return TopicBuilder.name("metrics-1m-dlt").partitions(3).replicas(1).build();
    }

    @Bean
    public NewTopic alertsDeadLetterTopic() {
        return TopicBuilder.name("alerts-dlt").partitions(3).replicas(1).build();
    }

    @Bean
    public NewTopic serviceLogsTopic() {
        return TopicBuilder.name("service-logs").partitions(3).replicas(1).build();
    }
}