package com.earhickenbick.fraud.infrastructure.persistence;

import com.earhickenbick.fraud.domain.model.ManualReviewCase;
import com.earhickenbick.fraud.domain.model.ReviewStatus;
import org.springframework.data.domain.Page;
import org.springframework.data.domain.Pageable;
import org.springframework.data.jpa.repository.JpaRepository;

import java.util.Optional;
import java.util.UUID;

public interface ManualReviewCaseRepository extends JpaRepository<ManualReviewCase, UUID> {
    Page<ManualReviewCase> findByStatusOrderByCreatedAtDesc(ReviewStatus status, Pageable pageable);
    Page<ManualReviewCase> findAllByOrderByCreatedAtDesc(Pageable pageable);
    Optional<ManualReviewCase> findByTransactionId(String transactionId);
}
