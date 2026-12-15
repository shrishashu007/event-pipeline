package com.engagement.pipeline.processing;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.engagement.pipeline.model.AcceptedEvent;
import com.engagement.pipeline.model.Channel;
import com.engagement.pipeline.model.EngagementEvent;
import com.engagement.pipeline.model.StoredRecord;
import com.engagement.pipeline.model.TenantConfig;
import com.engagement.pipeline.store.InMemoryEventStore;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

class EnrichingEventProcessorTest {

    private static final TenantConfig ACME = new TenantConfig("PRO", "eu-west");

    private final InMemoryEventStore store = new InMemoryEventStore();
    private final EnrichingEventProcessor processor =
            new EnrichingEventProcessor(new InMemoryTenantDirectory(Map.of("acme", ACME)), store);

    private static AcceptedEvent accepted(String tenantId, String eventId, long sequence) {
        return new AcceptedEvent(
                new EngagementEvent(eventId, tenantId, "cust-42", Channel.EMAIL, "hello", Instant.EPOCH), sequence);
    }

    @Test
    @DisplayName("R10: the stored record has the tenant's config and the attempt number")
    void enrichesAndStores() {
        ProcessingResult result = processor.process(accepted("acme", "evt-1", 5), 1);

        assertEquals(Outcome.SAVED, result.outcome());
        StoredRecord record = store.findByCustomer("acme", "cust-42").get(0);
        assertEquals(ACME, record.tenantConfig());
        assertEquals(1, record.attempts());
        assertEquals(5, record.sequence());
    }

    @Test
    @DisplayName("R11: a second copy is DUPLICATE, and the same submission again is ALREADY_SAVED")
    void reportsDuplicates() {
        processor.process(accepted("acme", "evt-1", 5), 1);

        assertEquals(Outcome.DUPLICATE, processor.process(accepted("acme", "evt-1", 6), 1).outcome());
        assertEquals(Outcome.ALREADY_SAVED, processor.process(accepted("acme", "evt-1", 5), 2).outcome());
        assertEquals(1, store.findByCustomer("acme", "cust-42").size());
    }

    @Test
    @DisplayName("R12: an unknown tenant is a permanent failure naming the tenant, and nothing is stored")
    void unknownTenantIsPermanent() {
        ProcessingResult result = processor.process(accepted("nobody", "evt-1", 1), 1);

        assertEquals(Outcome.PERMANENT_FAILURE, result.outcome());
        assertTrue(result.reason().contains("nobody"), result.reason());
        assertEquals(List.of(), store.findByCustomer("nobody", "cust-42"));
    }
}
