package com.engagement.pipeline.processing;

import com.engagement.pipeline.model.TenantConfig;
import java.util.Map;
import java.util.Optional;

/** A fixed set of tenants. The map is copied and never changes, so reads need no locking. */
public final class InMemoryTenantDirectory implements TenantDirectory {

    private final Map<String, TenantConfig> tenants;

    public InMemoryTenantDirectory(Map<String, TenantConfig> tenants) {
        this.tenants = Map.copyOf(tenants);
    }

    @Override
    public Optional<TenantConfig> find(String tenantId) {
        return Optional.ofNullable(tenants.get(tenantId));
    }
}
