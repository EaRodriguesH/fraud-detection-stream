package com.earhickenbick.fraud.infrastructure.redis;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.Map;
import java.util.Set;

public interface VelocityWindowStore {

    /**
     * Read-only preview of per-window velocity metrics (including the candidate transaction)
     * and whether the device has been seen before, without mutating Redis.
     */
    VelocitySnapshot previewMetrics(
            String accountId,
            String transactionId,
            BigDecimal amount,
            String deviceId,
            Instant eventTime,
            Set<Integer> windowSecondsSet
    );

    /**
     * Idempotently records a committed transaction in Redis sliding window and known devices set.
     */
    void recordCommitted(
            String accountId,
            String transactionId,
            BigDecimal amount,
            String deviceId,
            Instant eventTime,
            int maxRetentionSeconds
    );

    record WindowStats(long count, BigDecimal totalAmount) {}

    record VelocitySnapshot(
            Map<Integer, WindowStats> statsByWindowSeconds,
            boolean isNewDevice
    ) {
        public WindowStats forWindow(int windowSeconds) {
            return statsByWindowSeconds.getOrDefault(windowSeconds, new WindowStats(0L, BigDecimal.ZERO));
        }
    }
}
