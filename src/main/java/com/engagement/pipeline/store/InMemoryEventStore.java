package com.engagement.pipeline.store;

import com.engagement.pipeline.model.AcceptedEvent;
import com.engagement.pipeline.model.EngagementEvent;
import com.engagement.pipeline.model.StoredRecord;
import com.engagement.pipeline.model.TenantConfig;
import java.util.Comparator;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.atomic.AtomicLong;

/** An {@link EventStore} kept in memory. Everything is lost when the process stops. */
public final class InMemoryEventStore implements EventStore {

    /**
     * A record's identity. A record, not a joined string: with "tenant:event", tenant "a:b" with event "c" would
     * clash with tenant "a" with event "b:c".
     */
    private record RecordKey(String tenantId, String eventId) {}

    private final ConcurrentMap<RecordKey, StoredRecord> records = new ConcurrentHashMap<>();
    private final AtomicLong nextProcessedNumber = new AtomicLong(1);

    @Override
    public SaveResult save(AcceptedEvent accepted, TenantConfig tenantConfig, int attempts) {
        Objects.requireNonNull(accepted, "accepted");
        EngagementEvent event = accepted.event();

        // Taken before the insert, so a duplicate uses up a number. The gaps are harmless.
        StoredRecord candidate = new StoredRecord(
                event, accepted.sequence(), tenantConfig, attempts, nextProcessedNumber.getAndIncrement());

        // putIfAbsent checks and inserts in one atomic step. A separate "contains, then put" would let two
        // threads both see "absent" and both write.
        StoredRecord existing = records.putIfAbsent(new RecordKey(event.tenantId(), event.eventId()), candidate);

        if (existing == null) {
            return SaveResult.SAVED;
        }
        return existing.sequence() == accepted.sequence() ? SaveResult.ALREADY_SAVED : SaveResult.DUPLICATE;
    }

    /** Checks every record. Fine for viewing; a busy query path would need a second index per customer. */
    @Override
    public List<StoredRecord> findByCustomer(String tenantId, String customerId) {
        return records.values().stream()
                .filter(r -> r.event().tenantId().equals(tenantId) && r.event().customerId().equals(customerId))
                .sorted(Comparator.comparingLong(StoredRecord::processedNumber))
                .toList();
    }
}
