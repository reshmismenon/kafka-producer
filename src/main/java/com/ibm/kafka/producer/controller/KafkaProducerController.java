package com.ibm.kafka.producer.controller;

import com.ibm.kafka.producer.service.KafkaProducerService;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.util.HashMap;
import java.util.Map;

@RestController
@RequestMapping("/api/kafka")
public class KafkaProducerController {

    @Autowired
    private KafkaProducerService producerService;

    /**
     * Send a simple text message to Kafka
     * @param message The message to send
     * @return Response with status
     */
    @PostMapping("/publish")
    public ResponseEntity<Map<String, String>> publishMessage(@RequestBody String message) {
        try {
            producerService.sendMessage(message);
            
            Map<String, String> response = new HashMap<>();
            response.put("status", "success");
            response.put("message", "Message sent to Kafka topic");
            response.put("data", message);
            
            return ResponseEntity.ok(response);
        } catch (Exception e) {
            Map<String, String> response = new HashMap<>();
            response.put("status", "error");
            response.put("message", "Failed to send message: " + e.getMessage());
            
            return ResponseEntity.status(HttpStatus.INTERNAL_SERVER_ERROR).body(response);
        }
    }

    /**
     * Send a message with a key to Kafka
     * @param request Map containing key and message
     * @return Response with status
     */
    @PostMapping("/publish-with-key")
    public ResponseEntity<Map<String, String>> publishMessageWithKey(@RequestBody Map<String, String> request) {
        try {
            String key = request.get("key");
            String message = request.get("message");
            
            if (key == null || message == null) {
                Map<String, String> response = new HashMap<>();
                response.put("status", "error");
                response.put("message", "Both 'key' and 'message' fields are required");
                return ResponseEntity.badRequest().body(response);
            }
            
            producerService.sendMessage(key, message);
            
            Map<String, String> response = new HashMap<>();
            response.put("status", "success");
            response.put("message", "Message sent to Kafka topic with key");
            response.put("key", key);
            response.put("data", message);
            
            return ResponseEntity.ok(response);
        } catch (Exception e) {
            Map<String, String> response = new HashMap<>();
            response.put("status", "error");
            response.put("message", "Failed to send message: " + e.getMessage());
            
            return ResponseEntity.status(HttpStatus.INTERNAL_SERVER_ERROR).body(response);
        }
    }

    /**
     * Health check endpoint
     * @return Health status
     */
    @GetMapping("/health")
    public ResponseEntity<Map<String, String>> health() {
        Map<String, String> response = new HashMap<>();
        response.put("status", "UP");
        response.put("service", "Kafka Producer");
        return ResponseEntity.ok(response);
    }
}