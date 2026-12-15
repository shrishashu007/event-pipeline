package com.engagement.pipeline.store;

import com.engagement.pipeline.model.AcceptedEvent;
import com.engagement.pipeline.model.StoredRecord;
import com.engagement.pipeline.model.TenantConfig;
import java.util.List;

/**
 * Stores processed events, at most one record per {@code tenantId} + {@code eventId}.
 *
 * <p>Implementations must be safe to call from many threads at once.
 */
public interface EventStore {

    /**
     * Stores the event unless a record for it already exists. Checking and storing happen as one atomic step,
     * so concurrent saves of the same event create exactly one record.
     */
    SaveResult save(AcceptedEvent accepted, TenantConfig tenantConfig, int attempts);

    /** Returns one customer's records in the order they were stored, or an empty list. */
    List<StoredRecord> findByCustomer(String tenantId, String customerId);
}
