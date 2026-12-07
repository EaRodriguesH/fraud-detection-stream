package com.earhickenbick.fraud.api.controller;

import com.earhickenbick.fraud.application.service.FraudDetectionService;
import com.earhickenbick.fraud.domain.model.FraudDecision;
import com.earhickenbick.fraud.domain.model.ProcessedTransaction;
import com.earhickenbick.fraud.domain.model.TransactionEvent;
import jakarta.validation.Valid;
import org.springframework.data.domain.Page;
import org.springframework.data.domain.Pageable;
import org.springframework.data.web.PageableDefault;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import java.util.Map;

@RestController
@RequestMapping("/api/v1/transactions")
public class TransactionController {

    private final FraudDetectionService fraudService;

    public TransactionController(FraudDetectionService fraudService) {
        this.fraudService = fraudService;
    }

    @PostMapping
    public ResponseEntity<Map<String, Object>> ingestAsync(@Valid @RequestBody TransactionEvent event) {
        fraudService.publishIncoming(event);
        return ResponseEntity.status(HttpStatus.ACCEPTED).body(Map.of(
                "transactionId", event.transactionId(),
                "status", "ENQUEUED"
        ));
    }

    @PostMapping("/evaluate")
    public ResponseEntity<FraudDetectionService.ProcessingOutcome> evaluateSync(@Valid @RequestBody TransactionEvent event) {
        FraudDetectionService.ProcessingOutcome outcome = fraudService.processTransaction(event);
        HttpStatus status = outcome.deduplicated() ? HttpStatus.OK : HttpStatus.CREATED;
        return ResponseEntity.status(status).body(outcome);
    }

    @GetMapping
    public Page<ProcessedTransaction> list(
            @RequestParam(required = false) FraudDecision decision,
            @PageableDefault(size = 20) Pageable pageable
    ) {
        return fraudService.listTransactions(decision, pageable);
    }

    @GetMapping("/{transactionId}")
    public ProcessedTransaction get(@PathVariable String transactionId) {
        return fraudService.getTransaction(transactionId);
    }
}
