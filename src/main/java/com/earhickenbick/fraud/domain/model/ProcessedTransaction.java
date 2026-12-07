package com.earhickenbick.fraud.domain.model;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.EnumType;
import jakarta.persistence.Enumerated;
import jakarta.persistence.Id;
import jakarta.persistence.Table;

import java.math.BigDecimal;
import java.time.Instant;

@Entity
@Table(name = "processed_transactions")
public class ProcessedTransaction {

    @Id
    @Column(name = "transaction_id", length = 120)
    private String transactionId;

    @Column(name = "account_id", nullable = false, length = 120)
    private String accountId;

    @Column(nullable = false, precision = 19, scale = 2)
    private BigDecimal amount;

    @Column(nullable = false, length = 10)
    private String currency;

    @Column(name = "merchant_category", nullable = false, length = 60)
    private String merchantCategory;

    @Column(name = "country_code", nullable = false, length = 10)
    private String countryCode;

    @Column(name = "device_id", nullable = false, length = 120)
    private String deviceId;

    @Column(name = "event_timestamp", nullable = false)
    private Instant eventTimestamp;

    @Column(name = "risk_score", nullable = false)
    private int riskScore;

    @Enumerated(EnumType.STRING)
    @Column(nullable = false, length = 30)
    private FraudDecision decision;

    @Column(name = "triggered_rules_json", nullable = false, columnDefinition = "TEXT")
    private String triggeredRulesJson;

    @Column(name = "processed_at", nullable = false)
    private Instant processedAt;

    @Column(name = "published_at")
    private Instant publishedAt;

    protected ProcessedTransaction() {
    }

    public ProcessedTransaction(
            String transactionId,
            String accountId,
            BigDecimal amount,
            String currency,
            String merchantCategory,
            String countryCode,
            String deviceId,
            Instant eventTimestamp,
            int riskScore,
            FraudDecision decision,
            String triggeredRulesJson,
            Instant processedAt
    ) {
        this.transactionId = transactionId;
        this.accountId = accountId;
        this.amount = amount;
        this.currency = currency;
        this.merchantCategory = merchantCategory;
        this.countryCode = countryCode;
        this.deviceId = deviceId;
        this.eventTimestamp = eventTimestamp;
        this.riskScore = riskScore;
        this.decision = decision;
        this.triggeredRulesJson = triggeredRulesJson;
        this.processedAt = processedAt;
    }

    public String getTransactionId() { return transactionId; }
    public String getAccountId() { return accountId; }
    public BigDecimal getAmount() { return amount; }
    public String getCurrency() { return currency; }
    public String getMerchantCategory() { return merchantCategory; }
    public String getCountryCode() { return countryCode; }
    public String getDeviceId() { return deviceId; }
    public Instant getEventTimestamp() { return eventTimestamp; }
    public int getRiskScore() { return riskScore; }
    public FraudDecision getDecision() { return decision; }
    public String getTriggeredRulesJson() { return triggeredRulesJson; }
    public Instant getProcessedAt() { return processedAt; }
    public Instant getPublishedAt() { return publishedAt; }
    public void setPublishedAt(Instant publishedAt) { this.publishedAt = publishedAt; }
}
