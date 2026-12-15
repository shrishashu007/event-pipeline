package com.engagement.pipeline.processing;

import com.engagement.pipeline.model.AcceptedEvent;
import com.engagement.pipeline.model.TenantConfig;
import com.engagement.pipeline.store.EventStore;
import java.util.Objects;
import java.util.Optional;

/** Validates that the tenant exists, enriches the event with the tenant's config, and stores it. */
public final class EnrichingEventProcessor implements EventProcessor {

    private final TenantDirectory tenants;
    private final EventStore store;

    public EnrichingEventProcessor(TenantDirectory tenants, EventStore store) {
        this.tenants = Objects.requireNonNull(tenants, "tenants");
        this.store = Objects.requireNonNull(store, "store");
    }

    @Override
    public ProcessingResult process(AcceptedEvent accepted, int attempt) {
        String tenantId = accepted.event().tenantId();
        Optional<TenantConfig> config = tenants.find(tenantId);
        if (config.isEmpty()) {
            // Retrying can't make an unknown tenant appear, so this is permanent.
            return ProcessingResult.permanentFailure("Unknown tenant: " + tenantId);
        }
        return switch (store.save(accepted, config.get(), attempt)) {
            case SAVED -> ProcessingResult.of(Outcome.SAVED);
            case ALREADY_SAVED -> ProcessingResult.of(Outcome.ALREADY_SAVED);
            case DUPLICATE -> ProcessingResult.of(Outcome.DUPLICATE);
        };
    }
}
