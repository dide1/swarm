package com.fleettracker.config;

import com.fleettracker.dto.LocationUpdate;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.ConcurrentKafkaListenerContainerFactory;
import org.springframework.kafka.config.TopicBuilder;
import org.springframework.kafka.core.*;
import org.springframework.kafka.support.serializer.JsonDeserializer;
import org.springframework.kafka.support.serializer.JsonSerializer;

import java.util.HashMap;
import java.util.Map;

@Configuration
public class KafkaConfig {

    @Value("${spring.kafka.bootstrap-servers}")
    private String bootstrapServers;

    @Value("${fleet.ingestion.consumer-concurrency:8}")
    private int consumerConcurrency;

    @Bean
    public ConsumerFactory<String, LocationUpdate> locationConsumerFactory() {
        Map<String, Object> props = new HashMap<>();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(ConsumerConfig.GROUP_ID_CONFIG, "fleet-tracker");
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "latest");
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, true);
        props.put(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, 500);
        props.put(ConsumerConfig.FETCH_MIN_BYTES_CONFIG, 65536);
        props.put(ConsumerConfig.FETCH_MAX_WAIT_MS_CONFIG, 50);
        props.put(JsonDeserializer.TRUSTED_PACKAGES, "com.fleettracker.dto");
        props.put(JsonDeserializer.VALUE_DEFAULT_TYPE, LocationUpdate.class.getName());

        return new DefaultKafkaConsumerFactory<>(
                props,
                new StringDeserializer(),
                new JsonDeserializer<>(LocationUpdate.class, false));
    }

    @Bean
    public ConcurrentKafkaListenerContainerFactory<String, LocationUpdate>
            kafkaListenerContainerFactory() {
        ConcurrentKafkaListenerContainerFactory<String, LocationUpdate> factory =
                new ConcurrentKafkaListenerContainerFactory<>();
        factory.setConsumerFactory(locationConsumerFactory());
        factory.setConcurrency(consumerConcurrency);
        factory.setBatchListener(true);
        factory.getContainerProperties().setPollTimeout(3000);
        return factory;
    }

    // Auto-create topic with 24 partitions so we can run up to 24 consumers
    @Bean
    public org.apache.kafka.clients.admin.NewTopic locationUpdatesTopic() {
        return TopicBuilder.name("location-updates")
                .partitions(24)
                .replicas(1)
                .build();
    }

    // KafkaAdmin is auto-configured by Spring Boot when bootstrap-servers is set
}
