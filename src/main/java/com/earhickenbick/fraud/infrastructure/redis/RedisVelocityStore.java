package com.earhickenbick.fraud.infrastructure.redis;

import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.ZSetOperations;
import org.springframework.data.redis.core.script.DefaultRedisScript;
import org.springframework.stereotype.Component;

import java.math.BigDecimal;
import java.time.Duration;
import java.time.Instant;
import java.util.Collections;
import java.util.HashMap;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.function.Supplier;

@Component
public class RedisVelocityStore implements VelocityWindowStore {

    private static final long FUTURE_TOLERANCE_MS = 5 * 60 * 1000L;
    private static final long MIN_RETENTION_SECONDS = 25 * 3600L; // > 24h max accepted age
    private static final Duration LOCK_TTL = Duration.ofSeconds(10);
    private static final long LOCK_ACQUIRE_TIMEOUT_MS = 10_000L;

    private static final DefaultRedisScript<Long> UNLOCK_SCRIPT = new DefaultRedisScript<>(
            "if redis.call('get', KEYS[1]) == ARGV[1] then return redis.call('del', KEYS[1]) else return 0 end",
            Long.class
    );

    private final StringRedisTemplate redis;

    public RedisVelocityStore(StringRedisTemplate redis) {
        this.redis = redis;
    }

    @Override
    public <T> T withAccountLock(String accountId, Supplier<T> action) {
        String lockKey = "fraud:lock:acct:" + accountId;
        String token = UUID.randomUUID().toString();
        long deadline = System.currentTimeMillis() + LOCK_ACQUIRE_TIMEOUT_MS;

        boolean acquired = false;
        while (System.currentTimeMillis() < deadline) {
            Boolean ok = redis.opsForValue().setIfAbsent(lockKey, token, LOCK_TTL);
            if (Boolean.TRUE.equals(ok)) {
                acquired = true;
                break;
            }
            try {
                Thread.sleep(20L);
            } catch (InterruptedException ex) {
                Thread.currentThread().interrupt();
                throw new IllegalStateException("Interrupted while waiting for account velocity lock", ex);
            }
        }

        if (!acquired) {
            throw new IllegalStateException("Timed out acquiring account velocity lock for " + accountId);
        }

        try {
            return action.get();
        } finally {
            try {
                redis.execute(UNLOCK_SCRIPT, Collections.singletonList(lockKey), token);
            } catch (Exception ignored) {
                // lock will expire by TTL if Redis is unreachable
            }
        }
    }

    @Override
    public VelocitySnapshot previewMetrics(
            String accountId,
            String transactionId,
            BigDecimal amount,
            String deviceId,
            Instant eventTime,
            Instant receivedTime,
            Set<Integer> windowSecondsSet
    ) {
        long eventMs = eventTime.toEpochMilli();
        long receivedMs = receivedTime.toEpochMilli();
        int maxWindow = windowSecondsSet.stream().mapToInt(Integer::intValue).max().orElse(600);

        String eventTxKey = "fraud:velocity:tx:" + accountId;
        String rxTxKey = "fraud:velocity:rx:" + accountId;
        String devKey = "fraud:devices:" + accountId;

        Set<ZSetOperations.TypedTuple<String>> eventTuples = redis.opsForZSet()
                .rangeByScoreWithScores(eventTxKey, eventMs - (maxWindow * 1000L), eventMs + FUTURE_TOLERANCE_MS);
        Set<ZSetOperations.TypedTuple<String>> rxTuples = redis.opsForZSet()
                .rangeByScoreWithScores(rxTxKey, receivedMs - (maxWindow * 1000L), receivedMs + FUTURE_TOLERANCE_MS);

        Map<Integer, WindowStats> statsByWindow = new HashMap<>();
        for (int windowSec : windowSecondsSet) {
            if (windowSec <= 0) {
                continue;
            }
            WindowStats byEvent = computeWindowStats(
                    eventTuples, eventMs - (windowSec * 1000L), eventMs + FUTURE_TOLERANCE_MS, transactionId, amount);
            WindowStats byReceipt = computeWindowStats(
                    rxTuples, receivedMs - (windowSec * 1000L), receivedMs + FUTURE_TOLERANCE_MS, transactionId, amount);

            long effectiveCount = Math.max(byEvent.count(), byReceipt.count());
            BigDecimal effectiveAmount = byEvent.totalAmount().max(byReceipt.totalAmount());
            statsByWindow.put(windowSec, new WindowStats(effectiveCount, effectiveAmount));
        }

        Boolean alreadyKnown = redis.opsForSet().isMember(devKey, deviceId);
        boolean isNewDevice = !Boolean.TRUE.equals(alreadyKnown);

        return new VelocitySnapshot(statsByWindow, isNewDevice);
    }

    @Override
    public void recordCommitted(
            String accountId,
            String transactionId,
            BigDecimal amount,
            String deviceId,
            Instant eventTime,
            Instant receivedTime,
            int maxRetentionSeconds
    ) {
        long eventMs = eventTime.toEpochMilli();
        long receivedMs = receivedTime.toEpochMilli();
        long retentionSec = Math.max(MIN_RETENTION_SECONDS, maxRetentionSeconds);
        long pruneBeforeMs = receivedMs - (retentionSec * 1000L);

        String eventTxKey = "fraud:velocity:tx:" + accountId;
        String rxTxKey = "fraud:velocity:rx:" + accountId;
        String devKey = "fraud:devices:" + accountId;
        String member = transactionId + "|" + amount.toPlainString();

        redis.opsForZSet().add(eventTxKey, member, eventMs);
        redis.opsForZSet().removeRangeByScore(eventTxKey, Double.NEGATIVE_INFINITY, pruneBeforeMs);
        redis.expire(eventTxKey, Duration.ofSeconds(retentionSec + 3600L));

        redis.opsForZSet().add(rxTxKey, member, receivedMs);
        redis.opsForZSet().removeRangeByScore(rxTxKey, Double.NEGATIVE_INFINITY, pruneBeforeMs);
        redis.expire(rxTxKey, Duration.ofSeconds(retentionSec + 3600L));

        redis.opsForSet().add(devKey, deviceId);
        redis.expire(devKey, Duration.ofDays(30));
    }

    private WindowStats computeWindowStats(
            Set<ZSetOperations.TypedTuple<String>> tuples,
            long windowStartMs,
            long windowEndMs,
            String candidateTxId,
            BigDecimal candidateAmount
    ) {
        long count = 1L; // include candidate transaction
        BigDecimal total = candidateAmount;
        if (tuples != null) {
            for (ZSetOperations.TypedTuple<String> tuple : tuples) {
                String member = tuple.getValue();
                Double score = tuple.getScore();
                if (member == null || score == null) {
                    continue;
                }
                long ts = score.longValue();
                if (ts < windowStartMs || ts > windowEndMs) {
                    continue;
                }
                int sep = member.lastIndexOf('|');
                if (sep <= 0 || sep >= member.length() - 1) {
                    continue;
                }
                String existingTxId = member.substring(0, sep);
                if (existingTxId.equals(candidateTxId)) {
                    continue;
                }
                count++;
                total = total.add(new BigDecimal(member.substring(sep + 1)));
            }
        }
        return new WindowStats(count, total);
    }
}
