package com.earhickenbick.fraud.application.service;

import com.earhickenbick.fraud.domain.engine.FraudRuleEvaluator;
import com.earhickenbick.fraud.domain.exception.BrokerUnavailableException;
import com.earhickenbick.fraud.domain.exception.ConflictException;
import com.earhickenbick.fraud.domain.exception.InvalidInputException;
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
import jakarta.validation.ConstraintViolation;
import jakarta.validation.ConstraintViolationException;
import jakarta.validation.Validator;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.data.domain.Page;
import org.springframework.data.domain.Pageable;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.transaction.support.TransactionTemplate;

import java.math.BigDecimal;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;

@Service
public class FraudDetectionService {

    private static final Logger log = LoggerFactory.getLogger(FraudDetectionService.class);
    private static final Duration MAX_FUTURE_SKEW = Duration.ofMinutes(5);
    private static final Duration MAX_PAST_AGE = Duration.ofHours(24);
    private static final long KAFKA_SEND_TIMEOUT_SECONDS = 5L;

    private final FraudRuleRepository ruleRepository;
    private final ProcessedTransactionRepository txRepository;
    private final ManualReviewCaseRepository reviewRepository;
    private final VelocityWindowStore velocityStore;
    private final FraudRuleEvaluator evaluator;
    private final KafkaTemplate<String, String> kafkaTemplate;
    private final ObjectMapper objectMapper;
    private final Validator validator;
    private final TransactionTemplate transactionTemplate;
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
            Validator validator,
            TransactionTemplate transactionTemplate,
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
        this.validator = validator;
        this.transactionTemplate = transactionTemplate;
        this.incomingTopic = incomingTopic;
        this.decisionsTopic = decisionsTopic;
        this.alertsTopic = alertsTopic;

        this.processedCounter = Counter.builder("fraud.transactions.processed.total").register(meterRegistry);
        this.deduplicatedCounter = Counter.builder("fraud.transactions.deduplicated.total").register(meterRegistry);
        this.alertsCounter = Counter.builder("fraud.alerts.generated.total").register(meterRegistry);
    }

    public void publishIncoming(TransactionEvent rawEvent) {
        TransactionEvent event = validateAndNormalize(rawEvent);
        try {
            String payload = objectMapper.writeValueAsString(event);
            kafkaTemplate.send(incomingTopic, event.accountId(), payload)
                    .get(KAFKA_SEND_TIMEOUT_SECONDS, TimeUnit.SECONDS);
        } catch (InterruptedException ex) {
            Thread.currentThread().interrupt();
            throw new BrokerUnavailableException("Interrupted while publishing transaction to Kafka", ex);
        } catch (Exception ex) {
            throw new BrokerUnavailableException("Failed to publish transaction event to Kafka broker", ex);
        }
    }

    public ProcessingOutcome processTransaction(TransactionEvent rawEvent) {
        TransactionEvent event = validateAndNormalize(rawEvent);
        Instant receivedAt = Instant.now();

        // Fast-path idempotency check
        Optional<ProcessedTransaction> existing = txRepository.findById(event.transactionId());
        if (existing.isPresent()) {
            ProcessedTransaction found = existing.get();
            deduplicatedCounter.increment();
            if (found.getPublishedAt() == null) {
                publishPostCommitEvents(found);
            }
            return new ProcessingOutcome(found, true);
        }

        CommitResult committed = velocityStore.withAccountLock(event.accountId(), () -> {
            Optional<ProcessedTransaction> lockedExisting = txRepository.findById(event.transactionId());
            if (lockedExisting.isPresent()) {
                return new CommitResult(lockedExisting.get(), true);
            }

            List<FraudRule> activeRules = ruleRepository.findByEnabledTrueOrderByCodeAsc();
            Set<Integer> ruleWindows = activeRules.stream()
                    .map(FraudRule::getWindowSeconds)
                    .filter(w -> w > 0)
                    .collect(Collectors.toSet());
            int maxWindow = ruleWindows.stream().mapToInt(Integer::intValue).max().orElse(600);

            VelocityWindowStore.VelocitySnapshot preview = velocityStore.previewMetrics(
                    event.accountId(),
                    event.transactionId(),
                    event.amount(),
                    event.deviceId(),
                    event.timestamp(),
                    receivedAt,
                    ruleWindows
            );

            FraudRuleEvaluator.EvaluationResult eval = evaluator.evaluate(event, activeRules, preview);
            String triggeredJson = toJson(eval.triggeredRules());
            Instant now = Instant.now();

            CommitResult txResult = transactionTemplate.execute(status -> {
                int inserted = txRepository.insertIdempotent(
                        event.transactionId(),
                        event.accountId(),
                        event.amount(),
                        event.currency(),
                        event.merchantCategory(),
                        event.countryCode(),
                        event.deviceId(),
                        event.timestamp(),
                        eval.riskScore(),
                        eval.decision().name(),
                        triggeredJson,
                        now
                );

                if (inserted == 0) {
                    ProcessedTransaction winner = txRepository.findById(event.transactionId())
                            .orElseThrow(() -> new ConflictException("Concurrent idempotency conflict for " + event.transactionId()));
                    return new CommitResult(winner, true);
                }

                if (eval.decision() == FraudDecision.REVIEW || eval.decision() == FraudDecision.BLOCKED) {
                    ReviewPriority priority = eval.decision() == FraudDecision.BLOCKED
                            ? ReviewPriority.HIGH
                            : ReviewPriority.MEDIUM;
                    reviewRepository.insertIdempotent(
                            UUID.randomUUID(),
                            event.transactionId(),
                            event.accountId(),
                            event.amount(),
                            eval.riskScore(),
                            priority.name(),
                            triggeredJson,
                            now
                    );
                }

                ProcessedTransaction saved = txRepository.findById(event.transactionId()).orElseThrow();
                return new CommitResult(saved, false);
            });

            if (txResult == null) {
                throw new IllegalStateException("Transaction commit returned null for " + event.transactionId());
            }

            if (!txResult.deduplicated()) {
                velocityStore.recordCommitted(
                        event.accountId(),
                        event.transactionId(),
                        event.amount(),
                        event.deviceId(),
                        event.timestamp(),
                        receivedAt,
                        maxWindow
                );
            }
            return txResult;
        });

        if (committed.deduplicated()) {
            deduplicatedCounter.increment();
            if (committed.transaction().getPublishedAt() == null) {
                publishPostCommitEvents(committed.transaction());
            }
            return new ProcessingOutcome(committed.transaction(), true);
        }

        processedCounter.increment();
        if (committed.transaction().getDecision() == FraudDecision.REVIEW
                || committed.transaction().getDecision() == FraudDecision.BLOCKED) {
            alertsCounter.increment();
        }

        publishPostCommitEvents(committed.transaction());
        return new ProcessingOutcome(committed.transaction(), false);
    }

    @Scheduled(fixedDelayString = "${fraud.outbox.poll-ms:3000}")
    public int republishPendingEvents() {
        List<ProcessedTransaction> pending = txRepository.findUnpublished(50);
        int published = 0;
        for (ProcessedTransaction tx : pending) {
            if (publishPostCommitEvents(tx)) {
                published++;
            }
        }
        return published;
    }

    private boolean publishPostCommitEvents(ProcessedTransaction record) {
        try {
            String json = objectMapper.writeValueAsString(record);
            if (record.getDecision() == FraudDecision.REVIEW || record.getDecision() == FraudDecision.BLOCKED) {
                kafkaTemplate.send(alertsTopic, record.getAccountId(), json)
                        .get(KAFKA_SEND_TIMEOUT_SECONDS, TimeUnit.SECONDS);
            }
            kafkaTemplate.send(decisionsTopic, record.getAccountId(), json)
                    .get(KAFKA_SEND_TIMEOUT_SECONDS, TimeUnit.SECONDS);
            transactionTemplate.executeWithoutResult(
                    status -> txRepository.markPublished(record.getTransactionId(), Instant.now()));
            return true;
        } catch (InterruptedException ex) {
            Thread.currentThread().interrupt();
            log.warn("Interrupted while publishing decision for {}", record.getTransactionId());
            return false;
        } catch (Exception ex) {
            log.warn("Post-commit Kafka publish failed for {} (outbox will retry): {}",
                    record.getTransactionId(), ex.getMessage());
            return false;
        }
    }

    private TransactionEvent validateAndNormalize(TransactionEvent raw) {
        if (raw == null) {
            throw new InvalidInputException("Transaction event body is required");
        }
        Set<ConstraintViolation<TransactionEvent>> violations = validator.validate(raw);
        if (!violations.isEmpty()) {
            throw new ConstraintViolationException(violations);
        }

        Instant now = Instant.now();
        Instant ts = raw.timestamp() != null ? raw.timestamp() : now;
        if (ts.isAfter(now.plus(MAX_FUTURE_SKEW))) {
            throw new InvalidInputException("Transaction timestamp cannot be more than 5 minutes in the future");
        }
        if (ts.isBefore(now.minus(MAX_PAST_AGE))) {
            throw new InvalidInputException("Transaction timestamp is older than allowed retention window (24 hours)");
        }

        return new TransactionEvent(
                raw.transactionId().trim(),
                raw.accountId().trim(),
                raw.amount(),
                raw.currency().trim().toUpperCase(),
                raw.merchantCategory().trim().toUpperCase(),
                raw.countryCode().trim().toUpperCase(),
                raw.deviceId().trim(),
                ts
        );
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
        String validatedParams = validateParametersJson(cmd.parametersJson());
        FraudRule rule = new FraudRule(
                UUID.randomUUID(),
                code,
                cmd.name().trim(),
                cmd.ruleType(),
                cmd.enabled(),
                cmd.thresholdValue(),
                cmd.windowSeconds(),
                cmd.scoreWeight(),
                validatedParams,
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
        if (cmd.parametersJson() != null) rule.setParametersJson(validateParametersJson(cmd.parametersJson()));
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
        if (!reviewRepository.existsById(caseId)) {
            throw new ResourceNotFoundException("Manual review case not found: " + caseId);
        }
        int updated = reviewRepository.resolveIfOpen(caseId, resolution.name(), reviewer.trim(), notes, Instant.now());
        if (updated == 0) {
            ManualReviewCase current = reviewRepository.findById(caseId).orElseThrow();
            throw new ConflictException("Case already resolved as " + current.getStatus());
        }
        return reviewRepository.findById(caseId).orElseThrow();
    }

    private String validateParametersJson(String raw) {
        String value = (raw == null || raw.isBlank()) ? "{}" : raw;
        try {
            var tree = objectMapper.readTree(value);
            if (!tree.isObject()) {
                throw new InvalidInputException("parametersJson must be a valid JSON object");
            }
            return value;
        } catch (InvalidInputException ex) {
            throw ex;
        } catch (Exception ex) {
            throw new InvalidInputException("parametersJson must be valid JSON");
        }
    }

    private String toJson(Object obj) {
        try {
            return objectMapper.writeValueAsString(obj);
        } catch (Exception ex) {
            return "[]";
        }
    }

    private record CommitResult(ProcessedTransaction transaction, boolean deduplicated) {}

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
