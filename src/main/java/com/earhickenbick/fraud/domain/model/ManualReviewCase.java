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
@Table(name = "manual_review_cases")
public class ManualReviewCase {

    @Id
    private UUID id;

    @Column(name = "transaction_id", nullable = false, unique = true, length = 120)
    private String transactionId;

    @Column(name = "account_id", nullable = false, length = 120)
    private String accountId;

    @Column(nullable = false, precision = 19, scale = 2)
    private BigDecimal amount;

    @Column(name = "risk_score", nullable = false)
    private int riskScore;

    @Enumerated(EnumType.STRING)
    @Column(nullable = false, length = 20)
    private ReviewPriority priority;

    @Enumerated(EnumType.STRING)
    @Column(nullable = false, length = 30)
    private ReviewStatus status;

    @Column(name = "triggered_rules_json", nullable = false, columnDefinition = "TEXT")
    private String triggeredRulesJson;

    @Column(name = "reviewer_username", length = 120)
    private String reviewerUsername;

    @Column(name = "resolution_notes", columnDefinition = "TEXT")
    private String resolutionNotes;

    @Column(name = "created_at", nullable = false)
    private Instant createdAt;

    @Column(name = "resolved_at")
    private Instant resolvedAt;

    protected ManualReviewCase() {
    }

    public ManualReviewCase(
            UUID id,
            String transactionId,
            String accountId,
            BigDecimal amount,
            int riskScore,
            ReviewPriority priority,
            String triggeredRulesJson,
            Instant createdAt
    ) {
        this.id = id;
        this.transactionId = transactionId;
        this.accountId = accountId;
        this.amount = amount;
        this.riskScore = riskScore;
        this.priority = priority;
        this.status = ReviewStatus.OPEN;
        this.triggeredRulesJson = triggeredRulesJson;
        this.createdAt = createdAt;
    }

    public UUID getId() { return id; }
    public String getTransactionId() { return transactionId; }
    public String getAccountId() { return accountId; }
    public BigDecimal getAmount() { return amount; }
    public int getRiskScore() { return riskScore; }
    public ReviewPriority getPriority() { return priority; }
    public ReviewStatus getStatus() { return status; }
    public String getTriggeredRulesJson() { return triggeredRulesJson; }
    public String getReviewerUsername() { return reviewerUsername; }
    public String getResolutionNotes() { return resolutionNotes; }
    public Instant getCreatedAt() { return createdAt; }
    public Instant getResolvedAt() { return resolvedAt; }

    public void resolve(ReviewStatus resolution, String reviewer, String notes, Instant now) {
        this.status = resolution;
        this.reviewerUsername = reviewer;
        this.resolutionNotes = notes;
        this.resolvedAt = now;
    }
}
