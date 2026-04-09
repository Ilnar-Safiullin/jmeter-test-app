package com.example;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.atomic.AtomicInteger;

@RestController
@RequestMapping("/api")
public class DataController {

    private final ConcurrentLinkedQueue<String> dataQueue = new ConcurrentLinkedQueue<>();
    private final AtomicInteger queueSize = new AtomicInteger(0);

    @Autowired
    private KafkaProducerService kafkaProducerService;

    @Autowired
    private KafkaConsumerService kafkaConsumerService;

    @Value("${app.kafka.batch-size}")
    private int batchSize;

    @PostMapping("/data")
    public ResponseEntity<Void> saveData(@RequestBody Map<String, String> request) {
        String id = request.get("id");
        if (id != null && !id.trim().isEmpty()) {
            dataQueue.add(id);
            int currentSize = queueSize.incrementAndGet();

            if (currentSize >= batchSize) {
                sendBatchToKafka();
            }
        }
        return ResponseEntity.ok().build();
    }

    @GetMapping("/data")
    public ResponseEntity<Map<String, Object>> getData() {
        List<String> kafkaMessages = kafkaConsumerService.consumeAndClearMessages();
        List<String> currentQueue = new ArrayList<>(dataQueue);
        return ResponseEntity.ok(Map.of(
                "kafka_messages", kafkaMessages,
                "kafka_message_count", kafkaMessages.size(),
                "pending_in_queue", currentQueue,
                "queue_size", currentQueue.size()
        ));
    }

    @PostMapping("/data/flush")
    public ResponseEntity<Void> forceFlush() {
        if (!dataQueue.isEmpty()) {
            sendBatchToKafka();
        }
        return ResponseEntity.ok().build();
    }

    @GetMapping("/data/stats")
    public ResponseEntity<Map<String, Object>> getStats() {
        return ResponseEntity.ok(Map.of(
                "queue_size", queueSize.get(),
                "kafka_pending_messages", kafkaConsumerService.getPendingMessageCount(),
                "batch_size_threshold", batchSize
        ));
    }

    private synchronized void sendBatchToKafka() {
        if (queueSize.get() >= batchSize || !dataQueue.isEmpty()) {
            List<String> batch = new ArrayList<>();
            int batchCount = 0;

            while (batchCount < batchSize && !dataQueue.isEmpty()) {
                String id = dataQueue.poll();
                if (id != null) {
                    batch.add(id);
                    batchCount++;
                    queueSize.decrementAndGet();
                }
            }

            if (!batch.isEmpty()) {
                kafkaProducerService.sendBatch(batch);
                System.out.printf("Sent batch of %d IDs to Kafka%n", batch.size());
            }
        }
    }
}