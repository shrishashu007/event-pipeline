package com.engagement.pipeline.model;

/** The tenant settings that enrichment attaches to each stored record. */
public record TenantConfig(String plan, String region) {

    public TenantConfig {
        if (plan == null || plan.isBlank()) {
            throw new IllegalArgumentException("plan must not be blank");
        }
        if (region == null || region.isBlank()) {
            throw new IllegalArgumentException("region must not be blank");
        }
    }
}
