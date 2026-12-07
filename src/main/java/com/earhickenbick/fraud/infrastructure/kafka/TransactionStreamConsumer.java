package com.earhickenbick.fraud.infrastructure.kafka;

import com.earhickenbick.fraud.application.service.FraudDetectionService;
import com.earhickenbick.fraud.domain.exception.InvalidInputException;
import com.earhickenbick.fraud.domain.model.TransactionEvent;
import com.fasterxml.jackson.core.JsonProcessingException;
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
        TransactionEvent event;
        try {
            event = objectMapper.readValue(message, TransactionEvent.class);
        } catch (JsonProcessingException ex) {
            log.warn("Malformed Kafka transaction JSON; routing to DLT: {}", ex.getOriginalMessage());
            throw new InvalidInputException("Malformed transaction JSON: " + ex.getOriginalMessage());
        }
        fraudService.processTransaction(event);
    }
}
