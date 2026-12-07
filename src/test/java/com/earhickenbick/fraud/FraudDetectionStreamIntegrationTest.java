package com.earhickenbick.fraud;

import com.earhickenbick.fraud.application.service.FraudDetectionService;
import com.earhickenbick.fraud.domain.model.FraudDecision;
import com.earhickenbick.fraud.domain.model.ManualReviewCase;
import com.earhickenbick.fraud.domain.model.ProcessedTransaction;
import com.earhickenbick.fraud.domain.model.ReviewStatus;
import com.earhickenbick.fraud.domain.model.TransactionEvent;
import com.earhickenbick.fraud.infrastructure.persistence.ManualReviewCaseRepository;
import com.earhickenbick.fraud.infrastructure.persistence.ProcessedTransactionRepository;
import com.earhickenbick.fraud.infrastructure.security.ApiKeyAuthInterceptor;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.AutoConfigureMockMvc;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.testcontainers.service.connection.ServiceConnection;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.http.MediaType;
import org.springframework.kafka.test.context.EmbeddedKafka;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.test.web.servlet.MockMvc;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

import java.math.BigDecimal;
import java.net.URI;
import java.time.Duration;
import java.time.Instant;
import java.util.Optional;

import static org.assertj.core.api.Assertions.assertThat;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

@SpringBootTest
@AutoConfigureMockMvc
@Testcontainers
@EmbeddedKafka(partitions = 1, topics = {"transactions.incoming", "fraud.decisions", "fraud.alerts"})
class FraudDetectionStreamIntegrationTest {

    @Container
    @ServiceConnection
    static PostgreSQLContainer<?> postgres = new PostgreSQLContainer<>("postgres:16-alpine");

    @Container
    static GenericContainer<?> redis = new GenericContainer<>("redis:7-alpine").withExposedPorts(6379);

    @DynamicPropertySource
    static void registerProperties(DynamicPropertyRegistry registry) {
        registry.add("spring.data.redis.host", redis::getHost);
        registry.add("spring.data.redis.port", () -> redis.getMappedPort(6379));
        registry.add("spring.kafka.bootstrap-servers", () -> "${spring.embedded.kafka.brokers}");
    }

    @Autowired
    private MockMvc mockMvc;

    @Autowired
    private FraudDetectionService fraudService;

    @Autowired
    private ProcessedTransactionRepository txRepository;

    @Autowired
    private ManualReviewCaseRepository reviewRepository;

    @Autowired
    private StringRedisTemplate redisTemplate;

    @BeforeEach
    void cleanup() {
        reviewRepository.deleteAll();
        txRepository.deleteAll();
        var keys = redisTemplate.keys("fraud:*");
        if (keys != null && !keys.isEmpty()) {
            redisTemplate.delete(keys);
        }
    }

    @Test
    void processesStreamThroughKafkaCreatesReviewCaseAndResolvesIt() throws Exception {
        String txBody = """
                {
                  "transactionId": "tx-kafka-001",
                  "accountId": "acct-stream-1",
                  "amount": 7500.00,
                  "currency": "BRL",
                  "merchantCategory": "ELECTRONICS",
                  "countryCode": "XX",
                  "deviceId": "dev-unseen-9"
                }
                """;

        mockMvc.perform(post("/api/v1/transactions")
                        .header(ApiKeyAuthInterceptor.HEADER_NAME, "dev-fraud-api-key-change-me")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(txBody))
                .andExpect(status().isAccepted())
                .andExpect(jsonPath("$.status").value("ENQUEUED"));

        ProcessedTransaction processed = awaitTransaction("tx-kafka-001", Duration.ofSeconds(15));
        assertThat(processed.getDecision()).isEqualTo(FraudDecision.BLOCKED);
        assertThat(processed.getRiskScore()).isGreaterThanOrEqualTo(70);

        ManualReviewCase reviewCase = reviewRepository.findByTransactionId("tx-kafka-001").orElseThrow();
        assertThat(reviewCase.getStatus()).isEqualTo(ReviewStatus.OPEN);

        mockMvc.perform(post("/api/v1/review-queue/" + reviewCase.getId() + "/resolve")
                        .header(ApiKeyAuthInterceptor.HEADER_NAME, "dev-fraud-api-key-change-me")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("""
                                {
                                  "resolution": "CONFIRMED_FRAUD",
                                  "reviewerUsername": "analyst.julia",
                                  "notes": "Confirmed card-not-present anomaly"
                                }
                                """))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.status").value("CONFIRMED_FRAUD"));
    }

    @Test
    void deduplicatesReprocessedTransactionWithoutDoubleCountingVelocity() {
        TransactionEvent event = new TransactionEvent(
                "tx-idem-001", "acct-idem", new BigDecimal("6000.00"), "BRL", "RETAIL", "BR", "dev-1", Instant.now());

        FraudDetectionService.ProcessingOutcome first = fraudService.processTransaction(event);
        FraudDetectionService.ProcessingOutcome second = fraudService.processTransaction(event);

        assertThat(first.deduplicated()).isFalse();
        assertThat(second.deduplicated()).isTrue();
        assertThat(txRepository.count()).isEqualTo(1);
        assertThat(reviewRepository.count()).isEqualTo(1);
    }

    @Test
    void triggersVelocityRuleAcrossRapidTransactionsInRedisWindow() {
        Instant base = Instant.now();
        FraudDetectionService.ProcessingOutcome last = null;
        for (int i = 1; i <= 5; i++) {
            TransactionEvent tx = new TransactionEvent(
                    "tx-vel-" + i,
                    "acct-velocity",
                    new BigDecimal("400.00"),
                    "BRL",
                    "DIGITAL_GOODS",
                    "BR",
                    "dev-known",
                    base.plusSeconds(i)
            );
            last = fraudService.processTransaction(tx);
        }

        assertThat(last).isNotNull();
        assertThat(last.transaction().getDecision()).isEqualTo(FraudDecision.REVIEW);
        assertThat(last.transaction().getTriggeredRulesJson()).contains("VELOCITY_COUNT_5M");
    }

    @Test
    void listsConfigurableRulesFromFlywaySeed() throws Exception {
        mockMvc.perform(get("/api/v1/rules"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.length()").value(5));
    }

    @Test
    void rejectsMutatingEndpointsWithoutApiKey() throws Exception {
        mockMvc.perform(post("/api/v1/transactions")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{}"))
                .andExpect(status().isUnauthorized());

        mockMvc.perform(post(URI.create("/%61pi/v1/transactions"))
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{}"))
                .andExpect(status().isUnauthorized());

        mockMvc.perform(post(URI.create("/api;x=1/v1/transactions"))
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{}"))
                .andExpect(status().isUnauthorized());
    }

    private ProcessedTransaction awaitTransaction(String txId, Duration timeout) throws InterruptedException {
        Instant deadline = Instant.now().plus(timeout);
        while (Instant.now().isBefore(deadline)) {
            Optional<ProcessedTransaction> found = txRepository.findById(txId);
            if (found.isPresent()) {
                return found.get();
            }
            Thread.sleep(200);
        }
        throw new AssertionError("Timed out waiting for transaction " + txId + " to be consumed from Kafka");
    }
}
