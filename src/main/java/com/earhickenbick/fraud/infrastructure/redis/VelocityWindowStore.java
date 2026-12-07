package com.earhickenbick.fraud.infrastructure.redis;

import java.math.BigDecimal;
import java.time.Instant;

public interface VelocityWindowStore {

    VelocitySnapshot recordAndReadWindow(
            String accountId,
            String transactionId,
            BigDecimal amount,
            String deviceId,
            Instant eventTime,
            int maxWindowSeconds
    );

    record VelocitySnapshot(
            long countInWindow,
            BigDecimal amountInWindow,
            boolean isNewDevice
    ) {}
}
