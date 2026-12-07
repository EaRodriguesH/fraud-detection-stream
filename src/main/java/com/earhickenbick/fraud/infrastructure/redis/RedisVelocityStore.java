package com.earhickenbick.fraud.infrastructure.redis;

import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.ZSetOperations;
import org.springframework.stereotype.Component;

import java.math.BigDecimal;
import java.time.Duration;
import java.time.Instant;
import java.util.HashMap;
import java.util.Map;
import java.util.Set;

@Component
public class RedisVelocityStore implements VelocityWindowStore {

    private final StringRedisTemplate redis;

    public RedisVelocityStore(StringRedisTemplate redis) {
        this.redis = redis;
    }

    @Override
    public VelocitySnapshot previewMetrics(
            String accountId,
            String transactionId,
            BigDecimal amount,
            String deviceId,
            Instant eventTime,
            Set<Integer> windowSecondsSet
    ) {
        long eventMs = eventTime.toEpochMilli();
        int maxWindow = windowSecondsSet.stream().mapToInt(Integer::intValue).max().orElse(600);
        long oldestCutoffMs = eventMs - (Math.max(1, maxWindow) * 1000L);

        String txKey = "fraud:velocity:tx:" + accountId;
        String devKey = "fraud:devices:" + accountId;

        Set<ZSetOperations.TypedTuple<String>> tuples =
                redis.opsForZSet().rangeByScoreWithScores(txKey, oldestCutoffMs, eventMs);

        Map<Integer, WindowStats> statsByWindow = new HashMap<>();
        for (int windowSec : windowSecondsSet) {
            if (windowSec <= 0) {
                continue;
            }
            long windowStartMs = eventMs - (windowSec * 1000L);
            long count = 1L; // include candidate transaction
            BigDecimal total = amount;

            if (tuples != null) {
                for (ZSetOperations.TypedTuple<String> tuple : tuples) {
                    String member = tuple.getValue();
                    Double score = tuple.getScore();
                    if (member == null || score == null) {
                        continue;
                    }
                    long ts = score.longValue();
                    if (ts < windowStartMs || ts > eventMs) {
                        continue;
                    }
                    int sep = member.lastIndexOf('|');
                    if (sep <= 0 || sep >= member.length() - 1) {
                        continue;
                    }
                    String existingTxId = member.substring(0, sep);
                    if (existingTxId.equals(transactionId)) {
                        continue; // avoid double counting candidate if already present
                    }
                    count++;
                    total = total.add(new BigDecimal(member.substring(sep + 1)));
                }
            }
            statsByWindow.put(windowSec, new WindowStats(count, total));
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
            int maxRetentionSeconds
    ) {
        long eventMs = eventTime.toEpochMilli();
        long retentionSec = Math.max(3600L, maxRetentionSeconds);
        long pruneBeforeMs = Instant.now().toEpochMilli() - (retentionSec * 1000L);

        String txKey = "fraud:velocity:tx:" + accountId;
        String devKey = "fraud:devices:" + accountId;

        String member = transactionId + "|" + amount.toPlainString();
        redis.opsForZSet().add(txKey, member, eventMs);
        redis.opsForZSet().removeRangeByScore(txKey, Double.NEGATIVE_INFINITY, pruneBeforeMs);
        redis.expire(txKey, Duration.ofSeconds(retentionSec * 2L));

        redis.opsForSet().add(devKey, deviceId);
        redis.expire(devKey, Duration.ofDays(30));
    }
}
