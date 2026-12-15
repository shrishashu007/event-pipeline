package com.engagement.pipeline.store;

import static org.junit.jupiter.api.Assertions.assertEquals;

import com.engagement.pipeline.model.AcceptedEvent;
import com.engagement.pipeline.model.Channel;
import com.engagement.pipeline.model.EngagementEvent;
import com.engagement.pipeline.model.StoredRecord;
import com.engagement.pipeline.model.TenantConfig;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

class InMemoryEventStoreConcurrencyTest {

    private static final int THREADS = 32;
    private static final int ROUNDS = 200;
    private static final TenantConfig CONFIG = new TenantConfig("PRO", "eu-west");

    private final ExecutorService pool = Executors.newFixedThreadPool(THREADS);

    @AfterEach
    void stopPool() {
        pool.shutdownNow();
    }

    @Test
    @Timeout(60)
    @DisplayName("R3: many threads saving one event at once create exactly one record")
    void concurrentSavesCreateOneRecord() throws Exception {
        InMemoryEventStore store = new InMemoryEventStore();

        for (int round = 0; round < ROUNDS; round++) {
            String eventId = "evt-" + round;
            String customerId = "cust-" + round;
            CountDownLatch ready = new CountDownLatch(THREADS);
            CountDownLatch go = new CountDownLatch(1);
            List<Future<SaveResult>> results = new ArrayList<>();

            for (int t = 0; t < THREADS; t++) {
                // Each thread is a different submission, so it has its own sequence number.
                AcceptedEvent submission = new AcceptedEvent(
                        new EngagementEvent(eventId, "acme", customerId, Channel.CHAT, "copy " + t, Instant.EPOCH),
                        round * THREADS + t + 1L);
                results.add(pool.submit(() -> {
                    ready.countDown();
                    go.await(); // release every thread at the same moment
                    return store.save(submission, CONFIG, 1);
                }));
            }

            assertEquals(true, ready.await(10, TimeUnit.SECONDS), "threads did not start");
            go.countDown();

            int saved = 0;
            int duplicates = 0;
            for (Future<SaveResult> result : results) {
                switch (result.get(10, TimeUnit.SECONDS)) {
                    case SAVED -> saved++;
                    case DUPLICATE -> duplicates++;
                    case ALREADY_SAVED -> throw new AssertionError("no two threads share a sequence number");
                }
            }

            List<StoredRecord> records = store.findByCustomer("acme", customerId);
            assertEquals(1, saved, "round " + round + ": exactly one save must win");
            assertEquals(THREADS - 1, duplicates, "round " + round + ": every other save is a duplicate");
            assertEquals(1, records.size(), "round " + round + ": exactly one record");
        }
    }
}
