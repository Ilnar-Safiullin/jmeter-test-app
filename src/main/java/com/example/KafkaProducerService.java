package com.example;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;

import java.util.List;
import java.util.UUID;

@Service
public class KafkaProducerService {

    @Autowired
    private KafkaTemplate<String, String> kafkaTemplate;

    @Autowired
    private ObjectMapper objectMapper;

    @Value("${app.kafka.topic}")
    private String topic;

    public void sendBatch(List<String> ids) {
        try {
            String batchId = UUID.randomUUID().toString();
            IdBatchMessage message = new IdBatchMessage(batchId, ids);
            String jsonMessage = objectMapper.writeValueAsString(message);

            kafkaTemplate.send(topic, batchId, jsonMessage);
            System.out.printf("Sent batch %s with %d IDs to Kafka%n", batchId, ids.size());
        } catch (Exception e) {
            System.err.println("Error sending batch to Kafka: " + e.getMessage());
            e.printStackTrace();
        }
    }
}