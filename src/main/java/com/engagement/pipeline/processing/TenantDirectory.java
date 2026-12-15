package com.engagement.pipeline.processing;

import com.engagement.pipeline.model.TenantConfig;
import java.util.Optional;

/** Finds a tenant's settings. Must be safe to call from many threads at once. */
@FunctionalInterface
public interface TenantDirectory {

    Optional<TenantConfig> find(String tenantId);
}
