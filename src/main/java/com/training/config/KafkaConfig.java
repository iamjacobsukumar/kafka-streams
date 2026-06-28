package com.training.config;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.training.dto.Order;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.kstream.Consumed;
import org.apache.kafka.streams.kstream.KStream;
import org.apache.kafka.streams.kstream.Produced;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.annotation.EnableKafkaStreams;
import org.springframework.stereotype.Component;

@Configuration
@EnableKafkaStreams
@Component
public class KafkaConfig {

    private static final Logger log = LoggerFactory.getLogger(KafkaConfig.class);
    private final ObjectMapper objectMapper = new ObjectMapper();

    @Bean
    public KStream<String, String> kStreamPipeline(StreamsBuilder streamsBuilder) {

        // 1. Stream data out of the input topic
        KStream<String, String> rawOrderStream = streamsBuilder.stream(
                "input-orders",
                Consumed.with(Serdes.String(), Serdes.String())
        );

        // 2. Transform raw string JSON messages into domain objects, filter, and modify
        KStream<String, String> processedStream = rawOrderStream
                .mapValues(jsonValue -> {
                    try {
                        System.out.println("order-->"+jsonValue);
                        // Map JSON string to Order Object
                        return objectMapper.readValue(jsonValue, Order.class);
                    } catch (Exception e) {
                        log.error("Failed to deserialize JSON payload: {}", jsonValue, e);
                        return null; // Return null so we can filter it out safely next
                    }
                })
                .filter((key, order) -> order != null && order.getAmount() > 0) // Filter out error or empty records
                .filter((key, order) -> "PENDING".equalsIgnoreCase(order.getStatus())) // Process pending orders only
                .mapValues(order -> {
                    // Business Logic Transformation: Mark status as PROCESSED
                    order.setStatus("PROCESSED");
                    log.info("Successfully processed Order ID: {}", order.getOrderId());
                    try {
                        return objectMapper.writeValueAsString(order);
                    } catch (Exception e) {
                        log.error("Failed to re-serialize object", e);
                        return null;
                    }
                })
                .filter((key, jsonValue) -> jsonValue != null);

        // 3. Output the processed records to a downstream target sink topic
        processedStream.to(
                "processed-orders",
                Produced.with(Serdes.String(), Serdes.String())
        );

        return processedStream;
    }
}
