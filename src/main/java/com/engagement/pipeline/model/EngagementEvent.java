package com.engagement.pipeline.model;

import java.time.Instant;

/**
 * An event exactly as the sender gave it to us.
 *
 * <p>The constructor is a safety net: an invalid event can't exist anywhere in the pipeline. The HTTP layer
 * checks requests earlier, so that it can report every invalid field at once.
 */
public record EngagementEvent(
        String eventId,
        String tenantId,
        String customerId,
        Channel channel,
        String payload,
        Instant timestamp) {

    public EngagementEvent {
        requireNotBlank(eventId, "eventId");
        requireNotBlank(tenantId, "tenantId");
        requireNotBlank(customerId, "customerId");
        requireNotNull(channel, "channel");
        // An empty payload is allowed, for example a call with no transcript. A missing one isn't.
        requireNotNull(payload, "payload");
        requireNotNull(timestamp, "timestamp");
    }

    private static void requireNotBlank(String value, String field) {
        if (value == null || value.isBlank()) {
            throw new IllegalArgumentException(field + " must not be blank");
        }
    }

    private static void requireNotNull(Object value, String field) {
        if (value == null) {
            throw new IllegalArgumentException(field + " must not be missing");
        }
    }
}
