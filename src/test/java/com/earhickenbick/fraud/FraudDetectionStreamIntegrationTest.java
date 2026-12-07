package com.earhickenbick.fraud;

import com.earhickenbick.fraud.application.service.FraudDetectionService;
import com.earhickenbick.fraud.domain.model.FraudDecision;
import com.earhickenbick.fraud.domain.model.FraudRule;
import com.earhickenbick.fraud.domain.model.ManualReviewCase;
import com.earhickenbick.fraud.domain.model.ProcessedTransaction;
import com.earhickenbick.fraud.domain.model.ReviewStatus;
import com.earhickenbick.fraud.domain.model.TransactionEvent;
import com.earhickenbick.fraud.infrastructure.persistence.FraudRuleRepository;
import com.earhickenbick.fraud.infrastructure.persistence.ManualReviewCaseRepository;
import com.earhickenbick.fraud.infrastructure.persistence.ProcessedTransactionRepository;
import com.earhickenbick.fraud.infrastructure.redis.VelocityWindowStore;
import com.earhickenbick.fraud.infrastructure.security.ApiKeyAuthInterceptor;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.AutoConfigureMockMvc;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.testcontainers.service.connection.ServiceConnection;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.http.MediaType;
import org.springframework.kafka.core.DefaultKafkaConsumerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.test.EmbeddedKafkaBroker;
import org.springframework.kafka.test.context.EmbeddedKafka;
import org.springframework.kafka.test.utils.KafkaTestUtils;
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
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.Callable;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.patch;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

@SpringBootTest
@AutoConfigureMockMvc
@Testcontainers
@EmbeddedKafka(partitions = 1, topics = {
        "transactions.incoming",
        "transactions.incoming.DLT",
        "fraud.decisions",
        "fraud.alerts"
})
class FraudDetectionStreamIntegrationTest {

    private static final String API_KEY = "dev-fraud-api-key-change-me";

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
    private FraudRuleRepository ruleRepository;

    @Autowired
    private ProcessedTransactionRepository txRepository;

    @Autowired
    private ManualReviewCaseRepository reviewRepository;

    @Autowired
    private StringRedisTemplate redisTemplate;

    @Autowired
    private VelocityWindowStore velocityStore;

    @Autowired
    private KafkaTemplate<String, String> kafkaTemplate;

    @Autowired
    private EmbeddedKafkaBroker embeddedKafka;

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
                        .header(ApiKeyAuthInterceptor.HEADER_NAME, API_KEY)
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(txBody))
                .andExpect(status().isAccepted())
                .andExpect(jsonPath("$.status").value("ENQUEUED"));

        ProcessedTransaction processed = awaitTransaction("tx-kafka-001", Duration.ofSeconds(15));
        assertThat(processed.getDecision()).isEqualTo(FraudDecision.BLOCKED);
        assertThat(processed.getRiskScore()).isGreaterThanOrEqualTo(70);
        assertThat(processed.getPublishedAt()).isNotNull();

        ManualReviewCase reviewCase = reviewRepository.findByTransactionId("tx-kafka-001").orElseThrow();
        assertThat(reviewCase.getStatus()).isEqualTo(ReviewStatus.OPEN);

        mockMvc.perform(post("/api/v1/review-queue/" + reviewCase.getId() + "/resolve")
                        .header(ApiKeyAuthInterceptor.HEADER_NAME, API_KEY)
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
    void respectsPerRuleWindowSoEightMinuteOldTxDoNotTriggerFiveMinuteRule() {
        Instant now = Instant.now();
        Instant eightMinAgo = now.minusSeconds(480);

        for (int i = 1; i <= 4; i++) {
            Instant ts = eightMinAgo.plusSeconds(i);
            velocityStore.recordCommitted(
                    "acct-win", "tx-old-" + i, new BigDecimal("200.00"), "dev-1", ts, ts, 600);
        }

        FraudDetectionService.ProcessingOutcome current = fraudService.processTransaction(new TransactionEvent(
                "tx-now-5", "acct-win", new BigDecimal("200.00"), "BRL", "GROCERY", "BR", "dev-1", now
        ));

        assertThat(current.transaction().getDecision()).isEqualTo(FraudDecision.APPROVED);
        assertThat(current.transaction().getTriggeredRulesJson()).doesNotContain("VELOCITY_COUNT_5M");
    }

    @Test
    void outboxRepublishesUnpublishedTransactionsToKafka() {
        Instant now = Instant.now();
        ProcessedTransaction pending = new ProcessedTransaction(
                "tx-outbox-001", "acct-outbox", new BigDecimal("6200.00"), "BRL", "ELECTRONICS", "BR",
                "dev-o1", now, 45, FraudDecision.REVIEW, "[{\"code\":\"HIGH_AMOUNT\"}]", now
        );
        txRepository.saveAndFlush(pending);
        assertThat(txRepository.findById("tx-outbox-001").orElseThrow().getPublishedAt()).isNull();

        int republished = fraudService.republishPendingEvents();
        assertThat(republished).isGreaterThanOrEqualTo(1);
        assertThat(txRepository.findById("tx-outbox-001").orElseThrow().getPublishedAt()).isNotNull();
    }

    @Test
    void parallelDistinctTransactionsForSameAccountRespectVelocityRule() throws Exception {
        int total = 20;
        ExecutorService pool = Executors.newFixedThreadPool(10);
        CountDownLatch ready = new CountDownLatch(10);
        CountDownLatch start = new CountDownLatch(1);
        List<Callable<String>> tasks = new ArrayList<>();

        for (int i = 1; i <= total; i++) {
            final int idx = i;
            tasks.add(() -> {
                if (ready.getCount() > 0) {
                    ready.countDown();
                }
                start.await();
                String body = """
                        {
                          "transactionId": "tx-par-%d",
                          "accountId": "acct-parallel-vel",
                          "amount": 200.00,
                          "currency": "BRL",
                          "merchantCategory": "RETAIL",
                          "countryCode": "BR",
                          "deviceId": "dev-par-1"
                        }
                        """.formatted(idx);
                return mockMvc.perform(post("/api/v1/transactions/evaluate")
                                .header(ApiKeyAuthInterceptor.HEADER_NAME, API_KEY)
                                .contentType(MediaType.APPLICATION_JSON)
                                .content(body))
                        .andExpect(status().isCreated())
                        .andReturn().getResponse().getContentAsString();
            });
        }

        List<Future<String>> futures = tasks.stream().map(pool::submit).toList();
        ready.await();
        start.countDown();

        long approvedCount = 0;
        for (Future<String> f : futures) {
            if (f.get().contains("\"decision\":\"APPROVED\"")) {
                approvedCount++;
            }
        }
        pool.shutdown();

        assertThat(approvedCount).isLessThanOrEqualTo(4);
    }

    @Test
    void backdatedAndDecreasingTimestampsCannotBypassVelocityRule() {
        Instant twoHoursAgo = Instant.now().minusSeconds(7200);
        long backdatedReviewed = 0;
        for (int i = 1; i <= 8; i++) {
            var res = fraudService.processTransaction(new TransactionEvent(
                    "tx-back-" + i, "acct-backdated", new BigDecimal("200.00"), "BRL", "RETAIL", "BR",
                    "dev-b1", twoHoursAgo.plusSeconds(i)
            ));
            if (res.transaction().getDecision() != FraudDecision.APPROVED) {
                backdatedReviewed++;
            }
        }
        assertThat(backdatedReviewed).isEqualTo(4);

        Instant startTs = Instant.now();
        long decreasingReviewed = 0;
        for (int i = 0; i < 8; i++) {
            var res = fraudService.processTransaction(new TransactionEvent(
                    "tx-dec-" + i, "acct-decreasing", new BigDecimal("200.00"), "BRL", "RETAIL", "BR",
                    "dev-d1", startTs.minusSeconds(i)
            ));
            if (res.transaction().getDecision() != FraudDecision.APPROVED) {
                decreasingReviewed++;
            }
        }
        assertThat(decreasingReviewed).isEqualTo(4);
    }

    @Test
    void deduplicatesConcurrentRequestsWithout500OrDoubleRedisState() throws Exception {
        String body = """
                {
                  "transactionId": "tx-conc-001",
                  "accountId": "acct-conc",
                  "amount": 6000.00,
                  "currency": "BRL",
                  "merchantCategory": "RETAIL",
                  "countryCode": "BR",
                  "deviceId": "dev-conc-1"
                }
                """;

        int concurrency = 12;
        ExecutorService pool = Executors.newFixedThreadPool(concurrency);
        CountDownLatch ready = new CountDownLatch(concurrency);
        CountDownLatch start = new CountDownLatch(1);
        List<Callable<Integer>> tasks = new ArrayList<>();
        for (int i = 0; i < concurrency; i++) {
            tasks.add(() -> {
                ready.countDown();
                start.await();
                return mockMvc.perform(post("/api/v1/transactions/evaluate")
                                .header(ApiKeyAuthInterceptor.HEADER_NAME, API_KEY)
                                .contentType(MediaType.APPLICATION_JSON)
                                .content(body))
                        .andReturn().getResponse().getStatus();
            });
        }

        List<Future<Integer>> futures = tasks.stream().map(pool::submit).toList();
        ready.await();
        start.countDown();

        List<Integer> statuses = new ArrayList<>();
        for (Future<Integer> f : futures) {
            statuses.add(f.get());
        }
        pool.shutdown();

        assertThat(statuses.stream().filter(s -> s == 201).count()).isEqualTo(1);
        assertThat(statuses.stream().filter(s -> s == 200).count()).isEqualTo(concurrency - 1);
        assertThat(txRepository.count()).isEqualTo(1);
        assertThat(reviewRepository.count()).isEqualTo(1);
        assertThat(redisTemplate.opsForZSet().zCard("fraud:velocity:tx:acct-conc")).isEqualTo(1L);
    }

    @Test
    void rejectsFutureTimestampAndRoutesInvalidKafkaEventToDltWithoutTouchingRedis() throws Exception {
        Instant tomorrow = Instant.now().plusSeconds(86_400);
        String futureBody = """
                {
                  "transactionId": "tx-future-1",
                  "accountId": "acct-future",
                  "amount": 100.00,
                  "currency": "BRL",
                  "merchantCategory": "RETAIL",
                  "countryCode": "BR",
                  "deviceId": "dev-f1",
                  "timestamp": "%s"
                }
                """.formatted(tomorrow.toString());

        mockMvc.perform(post("/api/v1/transactions/evaluate")
                        .header(ApiKeyAuthInterceptor.HEADER_NAME, API_KEY)
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(futureBody))
                .andExpect(status().isBadRequest());

        assertThat(redisTemplate.opsForZSet().zCard("fraud:velocity:tx:acct-future")).isEqualTo(0L);
        assertThat(redisTemplate.opsForSet().isMember("fraud:devices:acct-future", "dev-f1")).isFalse();

        // Send negative-amount payload directly to Kafka -> must go to DLT without saving in DB or Redis
        String invalidKafkaPayload = """
                {
                  "transactionId": "tx-bad-kafka-1",
                  "accountId": "acct-bad-kafka",
                  "amount": -999.00,
                  "currency": "BRL",
                  "merchantCategory": "RETAIL",
                  "countryCode": "BR",
                  "deviceId": "dev-bad"
                }
                """;
        kafkaTemplate.send("transactions.incoming", "acct-bad-kafka", invalidKafkaPayload).get(5, TimeUnit.SECONDS);

        Map<String, Object> consumerProps = KafkaTestUtils.consumerProps("dlt-verifier", "true", embeddedKafka);
        consumerProps.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        try (Consumer<String, String> dltConsumer = new DefaultKafkaConsumerFactory<>(
                consumerProps, new StringDeserializer(), new StringDeserializer()).createConsumer()) {
            embeddedKafka.consumeFromAnEmbeddedTopic(dltConsumer, "transactions.incoming.DLT");
            ConsumerRecords<String, String> records = KafkaTestUtils.getRecords(dltConsumer, Duration.ofSeconds(10));
            assertThat(records.count()).isGreaterThanOrEqualTo(1);
            assertThat(records.iterator().next().value()).contains("tx-bad-kafka-1");
        }

        assertThat(txRepository.findById("tx-bad-kafka-1")).isEmpty();
        assertThat(redisTemplate.opsForZSet().zCard("fraud:velocity:tx:acct-bad-kafka")).isEqualTo(0L);
    }

    @Test
    void validatesRuleUpdateAndHandlesConcurrentReviewResolutionWith409() throws Exception {
        FraudRule rule = ruleRepository.findByCode("HIGH_RISK_COUNTRY").orElseThrow();

        mockMvc.perform(patch("/api/v1/rules/" + rule.getId())
                        .header(ApiKeyAuthInterceptor.HEADER_NAME, API_KEY)
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"scoreWeight\":-500}"))
                .andExpect(status().isBadRequest());

        mockMvc.perform(patch("/api/v1/rules/" + rule.getId())
                        .header(ApiKeyAuthInterceptor.HEADER_NAME, API_KEY)
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"parametersJson\":\"not-valid-json\"}"))
                .andExpect(status().isBadRequest());

        // Create a REVIEW case and resolve concurrently
        fraudService.processTransaction(new TransactionEvent(
                "tx-race-review", "acct-race", new BigDecimal("6000.00"), "BRL", "RETAIL", "BR", "dev-r1", Instant.now()));
        ManualReviewCase reviewCase = reviewRepository.findByTransactionId("tx-race-review").orElseThrow();

        ExecutorService pool = Executors.newFixedThreadPool(2);
        CountDownLatch ready = new CountDownLatch(2);
        CountDownLatch start = new CountDownLatch(1);

        Callable<Integer> confirmFraud = () -> {
            ready.countDown();
            start.await();
            return mockMvc.perform(post("/api/v1/review-queue/" + reviewCase.getId() + "/resolve")
                            .header(ApiKeyAuthInterceptor.HEADER_NAME, API_KEY)
                            .contentType(MediaType.APPLICATION_JSON)
                            .content("{\"resolution\":\"CONFIRMED_FRAUD\",\"reviewerUsername\":\"analyst.1\"}"))
                    .andReturn().getResponse().getStatus();
        };

        Callable<Integer> falsePositive = () -> {
            ready.countDown();
            start.await();
            return mockMvc.perform(post("/api/v1/review-queue/" + reviewCase.getId() + "/resolve")
                            .header(ApiKeyAuthInterceptor.HEADER_NAME, API_KEY)
                            .contentType(MediaType.APPLICATION_JSON)
                            .content("{\"resolution\":\"FALSE_POSITIVE\",\"reviewerUsername\":\"analyst.2\"}"))
                    .andReturn().getResponse().getStatus();
        };

        Future<Integer> f1 = pool.submit(confirmFraud);
        Future<Integer> f2 = pool.submit(falsePositive);
        ready.await();
        start.countDown();

        List<Integer> statuses = List.of(f1.get(), f2.get());
        pool.shutdown();

        assertThat(statuses).containsExactlyInAnyOrder(200, 409);
    }

    @Test
    void triggersVelocityRuleAcrossRapidTransactionsInRedisWindow() {
        Instant base = Instant.now().minusSeconds(10);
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
    void protectsBothReadAndWriteEndpointsWithApiKeyIncludingBypassPaths() throws Exception {
        // Read endpoints require API key (M5)
        mockMvc.perform(get("/api/v1/rules")).andExpect(status().isUnauthorized());
        mockMvc.perform(get("/api/v1/transactions")).andExpect(status().isUnauthorized());
        mockMvc.perform(get("/api/v1/review-queue")).andExpect(status().isUnauthorized());

        mockMvc.perform(get("/api/v1/rules")
                        .header(ApiKeyAuthInterceptor.HEADER_NAME, API_KEY))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.length()").value(5));

        // Write and path-bypass attempts without key -> 401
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
