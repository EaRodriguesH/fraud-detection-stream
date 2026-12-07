package com.earhickenbick.fraud.api.controller;

import com.earhickenbick.fraud.application.service.FraudDetectionService;
import com.earhickenbick.fraud.domain.model.FraudRule;
import com.earhickenbick.fraud.domain.model.RuleType;
import jakarta.validation.Valid;
import jakarta.validation.constraints.DecimalMax;
import jakarta.validation.constraints.DecimalMin;
import jakarta.validation.constraints.Digits;
import jakarta.validation.constraints.Max;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Size;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PatchMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import java.math.BigDecimal;
import java.util.List;
import java.util.UUID;

@RestController
@RequestMapping("/api/v1/rules")
public class RuleController {

    private final FraudDetectionService fraudService;

    public RuleController(FraudDetectionService fraudService) {
        this.fraudService = fraudService;
    }

    @GetMapping
    public List<FraudRule> list() {
        return fraudService.listRules();
    }

    @PostMapping
    public ResponseEntity<FraudRule> create(@Valid @RequestBody CreateRuleRequest req) {
        FraudRule created = fraudService.createRule(new FraudDetectionService.CreateRuleCommand(
                req.code(),
                req.name(),
                req.ruleType(),
                req.enabled() == null || req.enabled(),
                req.thresholdValue(),
                req.windowSeconds() != null ? req.windowSeconds() : 0,
                req.scoreWeight(),
                req.parametersJson() != null ? req.parametersJson() : "{}"
        ));
        return ResponseEntity.status(HttpStatus.CREATED).body(created);
    }

    @PatchMapping("/{id}")
    public FraudRule update(@PathVariable UUID id, @Valid @RequestBody UpdateRuleRequest req) {
        return fraudService.updateRule(id, new FraudDetectionService.UpdateRuleCommand(
                req.enabled(),
                req.thresholdValue(),
                req.windowSeconds(),
                req.scoreWeight(),
                req.parametersJson()
        ));
    }

    public record CreateRuleRequest(
            @NotBlank @Size(max = 64) String code,
            @NotBlank @Size(max = 150) String name,
            @NotNull RuleType ruleType,
            Boolean enabled,
            @NotNull @DecimalMin("0.00") @DecimalMax("999999999.99") @Digits(integer = 9, fraction = 2) BigDecimal thresholdValue,
            @Min(0) @Max(86400) Integer windowSeconds,
            @Min(1) @Max(1000) int scoreWeight,
            @Size(max = 4096) String parametersJson
    ) {}

    public record UpdateRuleRequest(
            Boolean enabled,
            @DecimalMin("0.00") @DecimalMax("999999999.99") @Digits(integer = 9, fraction = 2) BigDecimal thresholdValue,
            @Min(0) @Max(86400) Integer windowSeconds,
            @Min(1) @Max(1000) Integer scoreWeight,
            @Size(max = 4096) String parametersJson
    ) {}
}
