package com.earhickenbick.fraud.domain.engine;

import com.earhickenbick.fraud.domain.model.FraudDecision;
import com.earhickenbick.fraud.domain.model.FraudRule;
import com.earhickenbick.fraud.domain.model.TransactionEvent;
import com.earhickenbick.fraud.infrastructure.redis.VelocityWindowStore;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

@Component
public class FraudRuleEvaluator {

    private final ObjectMapper objectMapper;
    private final int reviewScoreThreshold;
    private final int blockScoreThreshold;

    public FraudRuleEvaluator(
            ObjectMapper objectMapper,
            @Value("${fraud.thresholds.review-score:40}") int reviewScoreThreshold,
            @Value("${fraud.thresholds.block-score:70}") int blockScoreThreshold
    ) {
        this.objectMapper = objectMapper;
        this.reviewScoreThreshold = reviewScoreThreshold;
        this.blockScoreThreshold = blockScoreThreshold;
    }

    public EvaluationResult evaluate(
            TransactionEvent event,
            List<FraudRule> activeRules,
            VelocityWindowStore.VelocitySnapshot velocity
    ) {
        int totalScore = 0;
        List<TriggeredRule> triggered = new ArrayList<>();

        for (FraudRule rule : activeRules) {
            if (!rule.isEnabled()) {
                continue;
            }
            boolean matched = switch (rule.getRuleType()) {
                case HIGH_AMOUNT -> event.amount().compareTo(rule.getThresholdValue()) >= 0;
                case VELOCITY_COUNT -> BigDecimal.valueOf(velocity.forWindow(rule.getWindowSeconds()).count())
                        .compareTo(rule.getThresholdValue()) >= 0;
                case VELOCITY_AMOUNT -> velocity.forWindow(rule.getWindowSeconds()).totalAmount()
                        .compareTo(rule.getThresholdValue()) >= 0;
                case HIGH_RISK_COUNTRY -> extractCountries(rule.getParametersJson())
                        .contains(event.countryCode().trim().toUpperCase());
                case NEW_DEVICE_HIGH_VALUE -> velocity.isNewDevice()
                        && event.amount().compareTo(rule.getThresholdValue()) >= 0;
            };

            if (matched) {
                totalScore += rule.getScoreWeight();
                triggered.add(new TriggeredRule(rule.getCode(), rule.getName(), rule.getScoreWeight()));
            }
        }

        FraudDecision decision;
        if (totalScore >= blockScoreThreshold) {
            decision = FraudDecision.BLOCKED;
        } else if (totalScore >= reviewScoreThreshold) {
            decision = FraudDecision.REVIEW;
        } else {
            decision = FraudDecision.APPROVED;
        }

        return new EvaluationResult(totalScore, decision, triggered);
    }

    private Set<String> extractCountries(String parametersJson) {
        Set<String> result = new HashSet<>();
        try {
            JsonNode root = objectMapper.readTree(parametersJson);
            JsonNode countries = root.get("countries");
            if (countries != null && countries.isArray()) {
                countries.forEach(n -> result.add(n.asText().trim().toUpperCase()));
            }
        } catch (Exception ignored) {
            // fallback empty set
        }
        return result;
    }

    public record TriggeredRule(String code, String name, int weight) {}

    public record EvaluationResult(int riskScore, FraudDecision decision, List<TriggeredRule> triggeredRules) {}
}
