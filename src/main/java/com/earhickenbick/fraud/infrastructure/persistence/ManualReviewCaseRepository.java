package com.earhickenbick.fraud.infrastructure.persistence;

import com.earhickenbick.fraud.domain.model.ManualReviewCase;
import com.earhickenbick.fraud.domain.model.ReviewStatus;
import org.springframework.data.domain.Page;
import org.springframework.data.domain.Pageable;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.Optional;
import java.util.UUID;

public interface ManualReviewCaseRepository extends JpaRepository<ManualReviewCase, UUID> {

    Page<ManualReviewCase> findByStatusOrderByCreatedAtDesc(ReviewStatus status, Pageable pageable);

    Page<ManualReviewCase> findAllByOrderByCreatedAtDesc(Pageable pageable);

    Optional<ManualReviewCase> findByTransactionId(String transactionId);

    @Modifying
    @Query(value = """
            INSERT INTO manual_review_cases (
                id, transaction_id, account_id, amount, risk_score, priority,
                status, triggered_rules_json, created_at
            ) VALUES (
                :id, :transactionId, :accountId, :amount, :riskScore, :priority,
                'OPEN', :triggeredRulesJson, :createdAt
            )
            ON CONFLICT (transaction_id) DO NOTHING
            """, nativeQuery = true)
    int insertIdempotent(
            @Param("id") UUID id,
            @Param("transactionId") String transactionId,
            @Param("accountId") String accountId,
            @Param("amount") BigDecimal amount,
            @Param("riskScore") int riskScore,
            @Param("priority") String priority,
            @Param("triggeredRulesJson") String triggeredRulesJson,
            @Param("createdAt") Instant createdAt
    );

    @Modifying(clearAutomatically = true, flushAutomatically = true)
    @Query(value = """
            UPDATE manual_review_cases
            SET status = :resolution,
                reviewer_username = :reviewer,
                resolution_notes = :notes,
                resolved_at = :resolvedAt
            WHERE id = :id AND status = 'OPEN'
            """, nativeQuery = true)
    int resolveIfOpen(
            @Param("id") UUID id,
            @Param("resolution") String resolution,
            @Param("reviewer") String reviewer,
            @Param("notes") String notes,
            @Param("resolvedAt") Instant resolvedAt
    );
}
