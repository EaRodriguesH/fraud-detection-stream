package com.earhickenbick.fraud.infrastructure.persistence;

import com.earhickenbick.fraud.domain.model.FraudRule;
import org.springframework.data.jpa.repository.JpaRepository;

import java.util.List;
import java.util.Optional;
import java.util.UUID;

public interface FraudRuleRepository extends JpaRepository<FraudRule, UUID> {
    List<FraudRule> findByEnabledTrueOrderByCodeAsc();
    Optional<FraudRule> findByCode(String code);
}
