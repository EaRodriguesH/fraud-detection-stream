package com.earhickenbick.fraud.domain.model;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.EnumType;
import jakarta.persistence.Enumerated;
import jakarta.persistence.Id;
import jakarta.persistence.Table;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.UUID;

@Entity
@Table(name = "fraud_rules")
public class FraudRule {

    @Id
    private UUID id;

    @Column(nullable = false, unique = true, length = 64)
    private String code;

    @Column(nullable = false, length = 150)
    private String name;

    @Enumerated(EnumType.STRING)
    @Column(name = "rule_type", nullable = false, length = 40)
    private RuleType ruleType;

    @Column(nullable = false)
    private boolean enabled = true;

    @Column(name = "threshold_value", nullable = false, precision = 19, scale = 2)
    private BigDecimal thresholdValue;

    @Column(name = "window_seconds", nullable = false)
    private int windowSeconds;

    @Column(name = "score_weight", nullable = false)
    private int scoreWeight;

    @Column(name = "parameters_json", nullable = false, columnDefinition = "TEXT")
    private String parametersJson = "{}";

    @Column(name = "updated_at", nullable = false)
    private Instant updatedAt;

    protected FraudRule() {
    }

    public FraudRule(
            UUID id,
            String code,
            String name,
            RuleType ruleType,
            boolean enabled,
            BigDecimal thresholdValue,
            int windowSeconds,
            int scoreWeight,
            String parametersJson,
            Instant updatedAt
    ) {
        this.id = id;
        this.code = code;
        this.name = name;
        this.ruleType = ruleType;
        this.enabled = enabled;
        this.thresholdValue = thresholdValue;
        this.windowSeconds = windowSeconds;
        this.scoreWeight = scoreWeight;
        this.parametersJson = parametersJson != null ? parametersJson : "{}";
        this.updatedAt = updatedAt;
    }

    public UUID getId() { return id; }
    public String getCode() { return code; }
    public String getName() { return name; }
    public RuleType getRuleType() { return ruleType; }
    public boolean isEnabled() { return enabled; }
    public BigDecimal getThresholdValue() { return thresholdValue; }
    public int getWindowSeconds() { return windowSeconds; }
    public int getScoreWeight() { return scoreWeight; }
    public String getParametersJson() { return parametersJson; }
    public Instant getUpdatedAt() { return updatedAt; }

    public void setEnabled(boolean enabled) { this.enabled = enabled; }
    public void setThresholdValue(BigDecimal thresholdValue) { this.thresholdValue = thresholdValue; }
    public void setWindowSeconds(int windowSeconds) { this.windowSeconds = windowSeconds; }
    public void setScoreWeight(int scoreWeight) { this.scoreWeight = scoreWeight; }
    public void setParametersJson(String parametersJson) { this.parametersJson = parametersJson; }
    public void setUpdatedAt(Instant updatedAt) { this.updatedAt = updatedAt; }
}
