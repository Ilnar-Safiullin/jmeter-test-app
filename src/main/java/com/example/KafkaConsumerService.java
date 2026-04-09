package com.example;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Service;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;

@Service
public class KafkaConsumerService {

    private final List<String> receivedMessages = new CopyOnWriteArrayList<>();

    @KafkaListener(topics = "${app.kafka.topic}", groupId = "${spring.kafka.consumer.group-id}")
    public void listen(ConsumerRecord<String, String> record) {
        String message = record.value();
        receivedMessages.add(message);
        System.out.printf("Received message from Kafka: key=%s, value=%s, partition=%d, offset=%d%n",
                record.key(), message, record.partition(), record.offset());
    }

    public List<String> consumeAndClearMessages() {
        List<String> messages = new ArrayList<>(receivedMessages);
        receivedMessages.clear();
        return messages;
    }

    public int getPendingMessageCount() {
        return receivedMessages.size();
    }
}