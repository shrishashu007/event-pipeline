package com.engagement.app.config;

import java.time.Duration;
import java.util.Map;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.bind.DefaultValue;

/**
 * Every setting under {@code pipeline.*} in {@code application.yml}. The defaults here match the user stories, so
 * the application still runs with the same settings if a value is left out of the file.
 */
@ConfigurationProperties("pipeline")
public record PipelineProperties(
        @DefaultValue("4") int workers,
        @DefaultValue("10000") int maxPending,
        @DefaultValue Retry retry,
        @DefaultValue("0.10") double simulatedFailureRate,
        @DefaultValue("60s") Duration throughputWindow,
        @DefaultValue("30s") Duration shutdownTimeout,
        @DefaultValue Demo demo,
        Map<String, Tenant> tenants) {

    public PipelineProperties {
        tenants = tenants == null ? Map.of() : Map.copyOf(tenants);
    }

    public record Retry(
            @DefaultValue("3") int maxAttempts,
            @DefaultValue("200ms") Duration firstWait,
            @DefaultValue("0.2") double maxExtra) {}

    public record Demo(
            @DefaultValue("true") boolean enabled,
            @DefaultValue("acme") String loadTenant) {}

    public record Tenant(String plan, String region) {}
}
