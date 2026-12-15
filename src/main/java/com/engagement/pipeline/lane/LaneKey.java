package com.engagement.pipeline.lane;

import com.engagement.pipeline.model.EngagementEvent;
import java.util.Objects;

/**
 * Identifies a lane. The tenant is part of the key because two tenants may use the same customer ID, and their
 * customers must not share a lane.
 */
public record LaneKey(String tenantId, String customerId) {

    public LaneKey {
        Objects.requireNonNull(tenantId, "tenantId");
        Objects.requireNonNull(customerId, "customerId");
    }

    public static LaneKey of(EngagementEvent event) {
        return new LaneKey(event.tenantId(), event.customerId());
    }
}
