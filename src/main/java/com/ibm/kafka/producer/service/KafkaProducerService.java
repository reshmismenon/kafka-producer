package com.ibm.kafka.producer.service;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.stereotype.Service;

import java.util.concurrent.CompletableFuture;

@Service
public class KafkaProducerService {

    private static final Logger logger = LoggerFactory.getLogger(KafkaProducerService.class);

    @Autowired
    private KafkaTemplate<String, String> kafkaTemplate;

    @Value("${kafka.topic.name}")
    private String topicName;

    /**
     * Send a message to Kafka topic
     * @param message The message to send
     * @return CompletableFuture with the result
     */
    public CompletableFuture<SendResult<String, String>> sendMessage(String message) {
        logger.info("Sending message to topic {}: {}", topicName, message);
        
        CompletableFuture<SendResult<String, String>> future = kafkaTemplate.send(topicName, message);
        
        future.whenComplete((result, ex) -> {
            if (ex == null) {
                logger.info("Message sent successfully to topic {} with offset: {}", 
                    topicName, result.getRecordMetadata().offset());
            } else {
                logger.error("Failed to send message to topic {}: {}", topicName, ex.getMessage());
            }
        });
        
        return future;
    }

    /**
     * Send a message with a key to Kafka topic
     * @param key The message key
     * @param message The message to send
     * @return CompletableFuture with the result
     */
    public CompletableFuture<SendResult<String, String>> sendMessage(String key, String message) {
        logger.info("Sending message with key {} to topic {}: {}", key, topicName, message);
        
        CompletableFuture<SendResult<String, String>> future = kafkaTemplate.send(topicName, key, message);
        
        future.whenComplete((result, ex) -> {
            if (ex == null) {
                logger.info("Message with key {} sent successfully to topic {} with offset: {}", 
                    key, topicName, result.getRecordMetadata().offset());
            } else {
                logger.error("Failed to send message with key {} to topic {}: {}", 
                    key, topicName, ex.getMessage());
            }
        });
        
        return future;
    }
}