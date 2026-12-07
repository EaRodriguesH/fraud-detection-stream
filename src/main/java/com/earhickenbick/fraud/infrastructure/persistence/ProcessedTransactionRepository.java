package com.earhickenbick.fraud.infrastructure.persistence;

import com.earhickenbick.fraud.domain.model.FraudDecision;
import com.earhickenbick.fraud.domain.model.ProcessedTransaction;
import org.springframework.data.domain.Page;
import org.springframework.data.domain.Pageable;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;

import java.math.BigDecimal;
import java.time.Instant;

public interface ProcessedTransactionRepository extends JpaRepository<ProcessedTransaction, String> {

    Page<ProcessedTransaction> findByDecisionOrderByProcessedAtDesc(FraudDecision decision, Pageable pageable);

    Page<ProcessedTransaction> findAllByOrderByProcessedAtDesc(Pageable pageable);

    @Modifying
    @Query(value = """
            INSERT INTO processed_transactions (
                transaction_id, account_id, amount, currency, merchant_category,
                country_code, device_id, event_timestamp, risk_score, decision,
                triggered_rules_json, processed_at
            ) VALUES (
                :transactionId, :accountId, :amount, :currency, :merchantCategory,
                :countryCode, :deviceId, :eventTimestamp, :riskScore, :decision,
                :triggeredRulesJson, :processedAt
            )
            ON CONFLICT (transaction_id) DO NOTHING
            """, nativeQuery = true)
    int insertIdempotent(
            @Param("transactionId") String transactionId,
            @Param("accountId") String accountId,
            @Param("amount") BigDecimal amount,
            @Param("currency") String currency,
            @Param("merchantCategory") String merchantCategory,
            @Param("countryCode") String countryCode,
            @Param("deviceId") String deviceId,
            @Param("eventTimestamp") Instant eventTimestamp,
            @Param("riskScore") int riskScore,
            @Param("decision") String decision,
            @Param("triggeredRulesJson") String triggeredRulesJson,
            @Param("processedAt") Instant processedAt
    );

    @Modifying(clearAutomatically = true, flushAutomatically = true)
    @Query(value = """
            UPDATE processed_transactions
            SET published_at = :publishedAt
            WHERE transaction_id = :transactionId AND published_at IS NULL
            """, nativeQuery = true)
    int markPublished(@Param("transactionId") String transactionId, @Param("publishedAt") Instant publishedAt);

    @Query(value = """
            SELECT * FROM processed_transactions
            WHERE published_at IS NULL
            ORDER BY processed_at ASC
            LIMIT :limit
            """, nativeQuery = true)
    java.util.List<ProcessedTransaction> findUnpublished(@Param("limit") int limit);
}
