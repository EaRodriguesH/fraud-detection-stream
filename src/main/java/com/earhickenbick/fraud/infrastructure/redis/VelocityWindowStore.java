package com.earhickenbick.fraud.infrastructure.redis;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.Map;
import java.util.Set;
import java.util.function.Supplier;

public interface VelocityWindowStore {

    /**
     * Acquires a per-account distributed lock to serialize velocity preview, DB commit, and Redis write.
     */
    <T> T withAccountLock(String accountId, Supplier<T> action);

    /**
     * Read-only preview of per-window velocity metrics (combining event-time and server-receipt-time windows)
     * and whether the device has been seen before, without mutating Redis.
     */
    VelocitySnapshot previewMetrics(
            String accountId,
            String transactionId,
            BigDecimal amount,
            String deviceId,
            Instant eventTime,
            Instant receivedTime,
            Set<Integer> windowSecondsSet
    );

    /**
     * Idempotently records a committed transaction in Redis sliding windows (event-time + server-time) and known devices set.
     */
    void recordCommitted(
            String accountId,
            String transactionId,
            BigDecimal amount,
            String deviceId,
            Instant eventTime,
            Instant receivedTime,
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
