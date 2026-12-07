package com.earhickenbick.fraud.infrastructure.redis;

import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Component;

import java.math.BigDecimal;
import java.time.Duration;
import java.time.Instant;
import java.util.Set;

@Component
public class RedisVelocityStore implements VelocityWindowStore {

    private final StringRedisTemplate redis;

    public RedisVelocityStore(StringRedisTemplate redis) {
        this.redis = redis;
    }

    @Override
    public VelocitySnapshot recordAndReadWindow(
            String accountId,
            String transactionId,
            BigDecimal amount,
            String deviceId,
            Instant eventTime,
            int maxWindowSeconds
    ) {
        long nowMs = eventTime.toEpochMilli();
        long cutoffMs = nowMs - (Math.max(60, maxWindowSeconds) * 1000L);
        String txKey = "fraud:velocity:tx:" + accountId;
        String devKey = "fraud:devices:" + accountId;

        String member = transactionId + "|" + amount.toPlainString();
        redis.opsForZSet().add(txKey, member, nowMs);
        redis.opsForZSet().removeRangeByScore(txKey, Double.NEGATIVE_INFINITY, cutoffMs - 1);
        redis.expire(txKey, Duration.ofSeconds(Math.max(300, maxWindowSeconds * 2L)));

        Set<String> members = redis.opsForZSet().rangeByScore(txKey, cutoffMs, Double.POSITIVE_INFINITY);
        long count = 0;
        BigDecimal totalAmount = BigDecimal.ZERO;
        if (members != null) {
            count = members.size();
            for (String m : members) {
                int idx = m.lastIndexOf('|');
                if (idx > 0 && idx < m.length() - 1) {
                    totalAmount = totalAmount.add(new BigDecimal(m.substring(idx + 1)));
                }
            }
        }

        Boolean alreadyKnown = redis.opsForSet().isMember(devKey, deviceId);
        boolean isNewDevice = !Boolean.TRUE.equals(alreadyKnown);
        redis.opsForSet().add(devKey, deviceId);
        redis.expire(devKey, Duration.ofDays(30));

        return new VelocitySnapshot(count, totalAmount, isNewDevice);
    }
}
