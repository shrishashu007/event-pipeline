package com.engagement.pipeline.model;

import java.util.Objects;

/**
 * The result of processing an event.
 *
 * @param sequence        the order in which the event was accepted
 * @param attempts        the attempts used by the run that stored it
 * @param processedNumber the order in which records were stored. There may be gaps; only the order matters
 */
public record StoredRecord(
        EngagementEvent event,
        long sequence,
        TenantConfig tenantConfig,
        int attempts,
        long processedNumber) {

    public StoredRecord {
        Objects.requireNonNull(event, "event");
        Objects.requireNonNull(tenantConfig, "tenantConfig");
        if (attempts < 1) {
            throw new IllegalArgumentException("attempts must be at least 1, was " + attempts);
        }
    }
}
