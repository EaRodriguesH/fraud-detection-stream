package com.earhickenbick.fraud.infrastructure.persistence;

import com.earhickenbick.fraud.domain.model.FraudDecision;
import com.earhickenbick.fraud.domain.model.ProcessedTransaction;
import org.springframework.data.domain.Page;
import org.springframework.data.domain.Pageable;
import org.springframework.data.jpa.repository.JpaRepository;

public interface ProcessedTransactionRepository extends JpaRepository<ProcessedTransaction, String> {
    Page<ProcessedTransaction> findByDecisionOrderByProcessedAtDesc(FraudDecision decision, Pageable pageable);
    Page<ProcessedTransaction> findAllByOrderByProcessedAtDesc(Pageable pageable);
}
