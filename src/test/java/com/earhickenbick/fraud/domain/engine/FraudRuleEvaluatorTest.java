package com.earhickenbick.fraud.domain.engine;

import com.earhickenbick.fraud.domain.model.FraudDecision;
import com.earhickenbick.fraud.domain.model.FraudRule;
import com.earhickenbick.fraud.domain.model.RuleType;
import com.earhickenbick.fraud.domain.model.TransactionEvent;
import com.earhickenbick.fraud.infrastructure.redis.VelocityWindowStore;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.List;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

class FraudRuleEvaluatorTest {

    private final FraudRuleEvaluator evaluator = new FraudRuleEvaluator(new ObjectMapper(), 40, 70);

    @Test
    void approvesLowRiskTransaction() {
        List<FraudRule> rules = sampleRules();
        TransactionEvent tx = new TransactionEvent(
                "tx-1", "acct-1", new BigDecimal("120.00"), "BRL", "GROCERY", "BR", "dev-1", Instant.now());

        var result = evaluator.evaluate(tx, rules, new VelocityWindowStore.VelocitySnapshot(1, new BigDecimal("120.00"), false));

        assertThat(result.decision()).isEqualTo(FraudDecision.APPROVED);
        assertThat(result.riskScore()).isZero();
        assertThat(result.triggeredRules()).isEmpty();
    }

    @Test
    void flagsHighAmountForReview() {
        List<FraudRule> rules = sampleRules();
        TransactionEvent tx = new TransactionEvent(
                "tx-2", "acct-1", new BigDecimal("5500.00"), "BRL", "TRAVEL", "BR", "dev-1", Instant.now());

        var result = evaluator.evaluate(tx, rules, new VelocityWindowStore.VelocitySnapshot(1, new BigDecimal("5500.00"), false));

        assertThat(result.decision()).isEqualTo(FraudDecision.REVIEW);
        assertThat(result.riskScore()).isEqualTo(45);
        assertThat(result.triggeredRules()).extracting(FraudRuleEvaluator.TriggeredRule::code).containsExactly("HIGH_AMOUNT");
    }

    @Test
    void blocksWhenMultipleRulesAccumulateAboveThreshold() {
        List<FraudRule> rules = sampleRules();
        TransactionEvent tx = new TransactionEvent(
                "tx-3", "acct-2", new BigDecimal("6000.00"), "BRL", "CRYPTO", "XX", "dev-new", Instant.now());

        var result = evaluator.evaluate(tx, rules, new VelocityWindowStore.VelocitySnapshot(6, new BigDecimal("15000.00"), true));

        assertThat(result.decision()).isEqualTo(FraudDecision.BLOCKED);
        assertThat(result.riskScore()).isEqualTo(175);
        assertThat(result.triggeredRules()).hasSize(5);
    }

    private List<FraudRule> sampleRules() {
        Instant now = Instant.now();
        return List.of(
                new FraudRule(UUID.randomUUID(), "HIGH_AMOUNT", "High Amount", RuleType.HIGH_AMOUNT, true, new BigDecimal("5000.00"), 0, 45, "{}", now),
                new FraudRule(UUID.randomUUID(), "VELOCITY_COUNT_5M", "Velocity Count", RuleType.VELOCITY_COUNT, true, new BigDecimal("5"), 300, 40, "{}", now),
                new FraudRule(UUID.randomUUID(), "VELOCITY_AMOUNT_10M", "Velocity Amount", RuleType.VELOCITY_AMOUNT, true, new BigDecimal("10000.00"), 600, 35, "{}", now),
                new FraudRule(UUID.randomUUID(), "HIGH_RISK_COUNTRY", "High Risk Country", RuleType.HIGH_RISK_COUNTRY, true, BigDecimal.ZERO, 0, 30, "{\"countries\":[\"XX\",\"ZZ\"]}", now),
                new FraudRule(UUID.randomUUID(), "NEW_DEVICE_HIGH_VALUE", "New Device High Value", RuleType.NEW_DEVICE_HIGH_VALUE, true, new BigDecimal("1500.00"), 0, 25, "{}", now)
        );
    }
}
