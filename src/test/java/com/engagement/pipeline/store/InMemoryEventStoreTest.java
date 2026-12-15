package com.engagement.pipeline.store;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.engagement.pipeline.model.AcceptedEvent;
import com.engagement.pipeline.model.Channel;
import com.engagement.pipeline.model.EngagementEvent;
import com.engagement.pipeline.model.StoredRecord;
import com.engagement.pipeline.model.TenantConfig;
import java.time.Instant;
import java.util.List;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

class InMemoryEventStoreTest {

    private static final Instant NOW = Instant.parse("2026-12-14T10:15:30Z");
    private static final TenantConfig CONFIG = new TenantConfig("PRO", "eu-west");

    private final InMemoryEventStore store = new InMemoryEventStore();

    private static AcceptedEvent accepted(String tenantId, String customerId, String eventId, String payload, long sequence) {
        return new AcceptedEvent(new EngagementEvent(eventId, tenantId, customerId, Channel.CHAT, payload, NOW), sequence);
    }

    private static AcceptedEvent accepted(String tenantId, String customerId, String eventId, long sequence) {
        return accepted(tenantId, customerId, eventId, "payload of " + eventId, sequence);
    }

    @Test
    @DisplayName("R2: a new event is stored with its fields, sequence, tenant config and attempts")
    void storesEveryField() {
        AcceptedEvent event = accepted("acme", "cust-42", "evt-1001", 318);

        assertEquals(SaveResult.SAVED, store.save(event, CONFIG, 2));

        List<StoredRecord> records = store.findByCustomer("acme", "cust-42");
        assertEquals(1, records.size());
        StoredRecord record = records.get(0);
        assertEquals(event.event(), record.event());
        assertEquals(318, record.sequence());
        assertEquals(CONFIG, record.tenantConfig());
        assertEquals(2, record.attempts());
        assertTrue(record.processedNumber() > 0);
    }

    @Test
    @DisplayName("R4: a duplicate with different content leaves the first record unchanged")
    void duplicateNeverChangesTheRecord() {
        store.save(accepted("acme", "cust-42", "evt-1001", "original", 1), CONFIG, 1);
        StoredRecord before = store.findByCustomer("acme", "cust-42").get(0);

        SaveResult result = store.save(
                accepted("acme", "cust-42", "evt-1001", "changed", 2), new TenantConfig("FREE", "us-east"), 3);

        assertEquals(SaveResult.DUPLICATE, result);
        assertEquals(List.of(before), store.findByCustomer("acme", "cust-42"));
    }

    @Test
    @DisplayName("R5: the same submission saved again gives ALREADY_SAVED and changes nothing")
    void sameSubmissionIsAlreadySaved() {
        AcceptedEvent event = accepted("acme", "cust-42", "evt-1001", 7);
        assertEquals(SaveResult.SAVED, store.save(event, CONFIG, 1));
        StoredRecord before = store.findByCustomer("acme", "cust-42").get(0);

        assertEquals(SaveResult.ALREADY_SAVED, store.save(event, CONFIG, 2));
        assertEquals(List.of(before), store.findByCustomer("acme", "cust-42"));
    }

    @Test
    @DisplayName("R6: the same eventId in two tenants creates two records")
    void eventIdsAreScopedByTenant() {
        assertEquals(SaveResult.SAVED, store.save(accepted("acme", "cust-42", "evt-1", 1), CONFIG, 1));
        assertEquals(SaveResult.SAVED, store.save(accepted("globex", "cust-42", "evt-1", 2), CONFIG, 1));

        assertEquals(1, store.findByCustomer("acme", "cust-42").size());
        assertEquals(1, store.findByCustomer("globex", "cust-42").size());
    }

    @Test
    @DisplayName("R6: IDs that would clash if joined with ':' stay separate")
    void keysDontClashWhenJoined() {
        assertEquals(SaveResult.SAVED, store.save(accepted("a:b", "cust-1", "c", 1), CONFIG, 1));
        assertEquals(SaveResult.SAVED, store.save(accepted("a", "cust-1", "b:c", 2), CONFIG, 1));
    }

    @Test
    @DisplayName("R7: only the requested tenant and customer's records are returned, in stored order")
    void findsOnlyThatCustomer() {
        store.save(accepted("acme", "cust-42", "evt-1", 1), CONFIG, 1);
        store.save(accepted("acme", "cust-7", "evt-2", 2), CONFIG, 1);
        store.save(accepted("globex", "cust-42", "evt-3", 3), CONFIG, 1);
        store.save(accepted("acme", "cust-42", "evt-4", 4), CONFIG, 1);

        List<String> eventIds = store.findByCustomer("acme", "cust-42").stream()
                .map(r -> r.event().eventId())
                .toList();

        assertEquals(List.of("evt-1", "evt-4"), eventIds);
    }

    @Test
    @DisplayName("R7: an unknown customer gives an empty list")
    void unknownCustomerIsEmpty() {
        store.save(accepted("acme", "cust-42", "evt-1", 1), CONFIG, 1);

        assertEquals(List.of(), store.findByCustomer("acme", "nobody"));
        assertEquals(List.of(), store.findByCustomer("nobody", "cust-42"));
    }

    @Test
    @DisplayName("R8: events saved one after another come back in that order, with rising processedNumber")
    void keepsTheOrderOfSaving() {
        // Saved in a different order from their sequence numbers, as happens after a replay (US7).
        store.save(accepted("acme", "cust-42", "evt-1002", 319), CONFIG, 1);
        store.save(accepted("acme", "cust-42", "evt-1003", 320), CONFIG, 1);
        store.save(accepted("acme", "cust-42", "evt-1001", 318), CONFIG, 1);

        List<StoredRecord> records = store.findByCustomer("acme", "cust-42");

        assertEquals(List.of(319L, 320L, 318L), records.stream().map(StoredRecord::sequence).toList());
        assertTrue(records.get(0).processedNumber() < records.get(1).processedNumber());
        assertTrue(records.get(1).processedNumber() < records.get(2).processedNumber());
    }
}
