package com.earhickenbick.fraud.api.controller;

import com.earhickenbick.fraud.application.service.FraudDetectionService;
import com.earhickenbick.fraud.domain.model.ManualReviewCase;
import com.earhickenbick.fraud.domain.model.ReviewStatus;
import jakarta.validation.Valid;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import org.springframework.data.domain.Page;
import org.springframework.data.domain.Pageable;
import org.springframework.data.web.PageableDefault;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import java.util.UUID;

@RestController
@RequestMapping("/api/v1/review-queue")
public class ReviewQueueController {

    private final FraudDetectionService fraudService;

    public ReviewQueueController(FraudDetectionService fraudService) {
        this.fraudService = fraudService;
    }

    @GetMapping
    public Page<ManualReviewCase> list(
            @RequestParam(required = false) ReviewStatus status,
            @PageableDefault(size = 20) Pageable pageable
    ) {
        return fraudService.listReviewQueue(status, pageable);
    }

    @PostMapping("/{id}/resolve")
    public ManualReviewCase resolve(@PathVariable UUID id, @Valid @RequestBody ResolveCaseRequest req) {
        return fraudService.resolveCase(id, req.resolution(), req.reviewerUsername(), req.notes());
    }

    public record ResolveCaseRequest(
            @NotNull ReviewStatus resolution,
            @NotBlank String reviewerUsername,
            String notes
    ) {}
}
