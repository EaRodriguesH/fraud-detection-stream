package com.earhickenbick.fraud.infrastructure.kafka;

import com.earhickenbick.fraud.application.service.FraudDetectionService;
import com.earhickenbick.fraud.domain.model.TransactionEvent;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

@Component
public class TransactionStreamConsumer {

    private static final Logger log = LoggerFactory.getLogger(TransactionStreamConsumer.class);

    private final FraudDetectionService fraudService;
    private final ObjectMapper objectMapper;

    public TransactionStreamConsumer(FraudDetectionService fraudService, ObjectMapper objectMapper) {
        this.fraudService = fraudService;
        this.objectMapper = objectMapper;
    }

    @KafkaListener(topics = "${fraud.topics.incoming:transactions.incoming}", groupId = "${spring.kafka.consumer.group-id:fraud-engine-group}")
    public void onTransaction(String message) {
        try {
            TransactionEvent event = objectMapper.readValue(message, TransactionEvent.class);
            fraudService.processTransaction(event);
        } catch (Exception ex) {
            log.error("Failed to process Kafka transaction payload: {}", ex.getMessage());
            throw new IllegalStateException("Malformed or failed transaction event", ex);
        }
    }
}
