package com.earhickenbick.fraud.application.service;

import com.earhickenbick.fraud.domain.engine.FraudRuleEvaluator;
import com.earhickenbick.fraud.domain.exception.ConflictException;
import com.earhickenbick.fraud.domain.exception.ResourceNotFoundException;
import com.earhickenbick.fraud.domain.model.FraudDecision;
import com.earhickenbick.fraud.domain.model.FraudRule;
import com.earhickenbick.fraud.domain.model.ManualReviewCase;
import com.earhickenbick.fraud.domain.model.ProcessedTransaction;
import com.earhickenbick.fraud.domain.model.ReviewPriority;
import com.earhickenbick.fraud.domain.model.ReviewStatus;
import com.earhickenbick.fraud.domain.model.RuleType;
import com.earhickenbick.fraud.domain.model.TransactionEvent;
import com.earhickenbick.fraud.infrastructure.persistence.FraudRuleRepository;
import com.earhickenbick.fraud.infrastructure.persistence.ManualReviewCaseRepository;
import com.earhickenbick.fraud.infrastructure.persistence.ProcessedTransactionRepository;
import com.earhickenbick.fraud.infrastructure.redis.VelocityWindowStore;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.data.domain.Page;
import org.springframework.data.domain.Pageable;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

@Service
public class FraudDetectionService {

    private static final Logger log = LoggerFactory.getLogger(FraudDetectionService.class);

    private final FraudRuleRepository ruleRepository;
    private final ProcessedTransactionRepository txRepository;
    private final ManualReviewCaseRepository reviewRepository;
    private final VelocityWindowStore velocityStore;
    private final FraudRuleEvaluator evaluator;
    private final KafkaTemplate<String, String> kafkaTemplate;
    private final ObjectMapper objectMapper;
    private final String incomingTopic;
    private final String decisionsTopic;
    private final String alertsTopic;

    private final Counter processedCounter;
    private final Counter deduplicatedCounter;
    private final Counter alertsCounter;

    public FraudDetectionService(
            FraudRuleRepository ruleRepository,
            ProcessedTransactionRepository txRepository,
            ManualReviewCaseRepository reviewRepository,
            VelocityWindowStore velocityStore,
            FraudRuleEvaluator evaluator,
            KafkaTemplate<String, String> kafkaTemplate,
            ObjectMapper objectMapper,
            MeterRegistry meterRegistry,
            @Value("${fraud.topics.incoming:transactions.incoming}") String incomingTopic,
            @Value("${fraud.topics.decisions:fraud.decisions}") String decisionsTopic,
            @Value("${fraud.topics.alerts:fraud.alerts}") String alertsTopic
    ) {
        this.ruleRepository = ruleRepository;
        this.txRepository = txRepository;
        this.reviewRepository = reviewRepository;
        this.velocityStore = velocityStore;
        this.evaluator = evaluator;
        this.kafkaTemplate = kafkaTemplate;
        this.objectMapper = objectMapper;
        this.incomingTopic = incomingTopic;
        this.decisionsTopic = decisionsTopic;
        this.alertsTopic = alertsTopic;

        this.processedCounter = Counter.builder("fraud.transactions.processed.total").register(meterRegistry);
        this.deduplicatedCounter = Counter.builder("fraud.transactions.deduplicated.total").register(meterRegistry);
        this.alertsCounter = Counter.builder("fraud.alerts.generated.total").register(meterRegistry);
    }

    public void publishIncoming(TransactionEvent event) {
        try {
            String payload = objectMapper.writeValueAsString(event);
            kafkaTemplate.send(incomingTopic, event.accountId(), payload);
        } catch (Exception ex) {
            throw new IllegalStateException("Failed to publish transaction event to Kafka", ex);
        }
    }

    @Transactional
    public ProcessingOutcome processTransaction(TransactionEvent rawEvent) {
        TransactionEvent event = new TransactionEvent(
                rawEvent.transactionId().trim(),
                rawEvent.accountId().trim(),
                rawEvent.amount(),
                rawEvent.currency().trim().toUpperCase(),
                rawEvent.merchantCategory().trim().toUpperCase(),
                rawEvent.countryCode().trim().toUpperCase(),
                rawEvent.deviceId().trim(),
                rawEvent.timestamp() != null ? rawEvent.timestamp() : Instant.now()
        );

        Optional<ProcessedTransaction> existing = txRepository.findById(event.transactionId());
        if (existing.isPresent()) {
            deduplicatedCounter.increment();
            log.debug("Deduplicated transaction {} (already processed as {})",
                    event.transactionId(), existing.get().getDecision());
            return new ProcessingOutcome(existing.get(), true);
        }

        List<FraudRule> activeRules = ruleRepository.findByEnabledTrueOrderByCodeAsc();
        int maxWindow = activeRules.stream().mapToInt(FraudRule::getWindowSeconds).max().orElse(600);

        VelocityWindowStore.VelocitySnapshot velocity = velocityStore.recordAndReadWindow(
                event.accountId(),
                event.transactionId(),
                event.amount(),
                event.deviceId(),
                event.timestamp(),
                maxWindow
        );

        FraudRuleEvaluator.EvaluationResult eval = evaluator.evaluate(event, activeRules, velocity);
        String triggeredJson = toJson(eval.triggeredRules());
        Instant now = Instant.now();

        ProcessedTransaction record = new ProcessedTransaction(
                event.transactionId(),
                event.accountId(),
                event.amount(),
                event.currency(),
                event.merchantCategory(),
                event.countryCode(),
                event.deviceId(),
                event.timestamp(),
                eval.riskScore(),
                eval.decision(),
                triggeredJson,
                now
        );

        try {
            txRepository.saveAndFlush(record);
        } catch (DataIntegrityViolationException ex) {
            deduplicatedCounter.increment();
            ProcessedTransaction concurrent = txRepository.findById(event.transactionId()).orElseThrow(() -> ex);
            return new ProcessingOutcome(concurrent, true);
        }

        processedCounter.increment();

        if (eval.decision() == FraudDecision.REVIEW || eval.decision() == FraudDecision.BLOCKED) {
            ReviewPriority priority = eval.decision() == FraudDecision.BLOCKED
                    ? ReviewPriority.HIGH
                    : ReviewPriority.MEDIUM;
            if (reviewRepository.findByTransactionId(event.transactionId()).isEmpty()) {
                reviewRepository.save(new ManualReviewCase(
                        UUID.randomUUID(),
                        event.transactionId(),
                        event.accountId(),
                        event.amount(),
                        eval.riskScore(),
                        priority,
                        triggeredJson,
                        now
                ));
            }
            alertsCounter.increment();
            publishJsonSafe(alertsTopic, event.accountId(), record);
        }

        publishJsonSafe(decisionsTopic, event.accountId(), record);
        return new ProcessingOutcome(record, false);
    }

    @Transactional(readOnly = true)
    public Page<ProcessedTransaction> listTransactions(FraudDecision decision, Pageable pageable) {
        if (decision != null) {
            return txRepository.findByDecisionOrderByProcessedAtDesc(decision, pageable);
        }
        return txRepository.findAllByOrderByProcessedAtDesc(pageable);
    }

    @Transactional(readOnly = true)
    public ProcessedTransaction getTransaction(String transactionId) {
        return txRepository.findById(transactionId)
                .orElseThrow(() -> new ResourceNotFoundException("Transaction not found: " + transactionId));
    }

    @Transactional(readOnly = true)
    public List<FraudRule> listRules() {
        return ruleRepository.findAll();
    }

    @Transactional
    public FraudRule createRule(CreateRuleCommand cmd) {
        String code = cmd.code().trim().toUpperCase();
        if (ruleRepository.findByCode(code).isPresent()) {
            throw new ConflictException("Fraud rule already exists with code: " + code);
        }
        FraudRule rule = new FraudRule(
                UUID.randomUUID(),
                code,
                cmd.name().trim(),
                cmd.ruleType(),
                cmd.enabled(),
                cmd.thresholdValue(),
                cmd.windowSeconds(),
                cmd.scoreWeight(),
                cmd.parametersJson(),
                Instant.now()
        );
        return ruleRepository.save(rule);
    }

    @Transactional
    public FraudRule updateRule(UUID id, UpdateRuleCommand cmd) {
        FraudRule rule = ruleRepository.findById(id)
                .orElseThrow(() -> new ResourceNotFoundException("Fraud rule not found: " + id));
        if (cmd.enabled() != null) rule.setEnabled(cmd.enabled());
        if (cmd.thresholdValue() != null) rule.setThresholdValue(cmd.thresholdValue());
        if (cmd.windowSeconds() != null) rule.setWindowSeconds(cmd.windowSeconds());
        if (cmd.scoreWeight() != null) rule.setScoreWeight(cmd.scoreWeight());
        if (cmd.parametersJson() != null) rule.setParametersJson(cmd.parametersJson());
        rule.setUpdatedAt(Instant.now());
        return ruleRepository.save(rule);
    }

    @Transactional(readOnly = true)
    public Page<ManualReviewCase> listReviewQueue(ReviewStatus status, Pageable pageable) {
        if (status != null) {
            return reviewRepository.findByStatusOrderByCreatedAtDesc(status, pageable);
        }
        return reviewRepository.findAllByOrderByCreatedAtDesc(pageable);
    }

    @Transactional
    public ManualReviewCase resolveCase(UUID caseId, ReviewStatus resolution, String reviewer, String notes) {
        if (resolution == ReviewStatus.OPEN) {
            throw new ConflictException("Resolution must be CONFIRMED_FRAUD or FALSE_POSITIVE");
        }
        ManualReviewCase reviewCase = reviewRepository.findById(caseId)
                .orElseThrow(() -> new ResourceNotFoundException("Manual review case not found: " + caseId));
        if (reviewCase.getStatus() != ReviewStatus.OPEN) {
            throw new ConflictException("Case already resolved as " + reviewCase.getStatus());
        }
        reviewCase.resolve(resolution, reviewer, notes, Instant.now());
        return reviewRepository.save(reviewCase);
    }

    private void publishJsonSafe(String topic, String key, Object payload) {
        try {
            kafkaTemplate.send(topic, key, objectMapper.writeValueAsString(payload));
        } catch (Exception ex) {
            log.warn("Failed to publish to topic {}: {}", topic, ex.getMessage());
        }
    }

    private String toJson(Object obj) {
        try {
            return objectMapper.writeValueAsString(obj);
        } catch (Exception ex) {
            return "[]";
        }
    }

    public record ProcessingOutcome(ProcessedTransaction transaction, boolean deduplicated) {}

    public record CreateRuleCommand(
            String code,
            String name,
            RuleType ruleType,
            boolean enabled,
            BigDecimal thresholdValue,
            int windowSeconds,
            int scoreWeight,
            String parametersJson
    ) {}

    public record UpdateRuleCommand(
            Boolean enabled,
            BigDecimal thresholdValue,
            Integer windowSeconds,
            Integer scoreWeight,
            String parametersJson
    ) {}
}
