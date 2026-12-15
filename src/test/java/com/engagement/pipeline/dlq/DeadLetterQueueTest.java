package com.engagement.pipeline.dlq;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.engagement.pipeline.model.AcceptedEvent;
import com.engagement.pipeline.model.Channel;
import com.engagement.pipeline.model.EngagementEvent;
import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

class DeadLetterQueueTest {

    private static final Instant FAILED_AT = Instant.parse("2026-12-14T10:15:31Z");

    private final DeadLetterQueue dlq = new DeadLetterQueue();

    private static AcceptedEvent accepted(String eventId, long sequence) {
        return new AcceptedEvent(
                new EngagementEvent(eventId, "acme", "cust-42", Channel.CHAT, "hi", Instant.EPOCH), sequence);
    }

    @Test
    @DisplayName("R10: an empty DLQ lists nothing")
    void emptyListsNothing() {
        assertEquals(List.of(), dlq.list());
        assertEquals(0, dlq.size());
    }

    @Test
    @DisplayName("R10: entries keep every field and are listed oldest first")
    void listsOldestFirst() {
        DeadLetter first = dlq.add(accepted("evt-1", 318), "timeout", FailureType.TEMPORARY, 3, FAILED_AT);
        DeadLetter second = dlq.add(accepted("evt-2", 319), "unknown tenant", FailureType.PERMANENT, 1, FAILED_AT);

        assertEquals(List.of(first, second), dlq.list());
        assertEquals("dlq-1", first.id());
        assertEquals(318, first.event().sequence());
        assertEquals("timeout", first.reason());
        assertEquals(FailureType.TEMPORARY, first.failureType());
        assertEquals(3, first.attempts());
        assertEquals(FAILED_AT, first.failedAt());
    }

    @Test
    @DisplayName("R13: take removes an entry once; unknown or malformed ids find nothing")
    void takeRemovesOnce() {
        DeadLetter entry = dlq.add(accepted("evt-1", 1), "timeout", FailureType.TEMPORARY, 3, FAILED_AT);

        assertEquals(Optional.of(entry), dlq.take("dlq-1"));
        assertEquals(Optional.empty(), dlq.take("dlq-1"));
        assertEquals(Optional.empty(), dlq.take("dlq-999"));
        assertEquals(Optional.empty(), dlq.take("nonsense"));
        assertEquals(Optional.empty(), dlq.take("dlq-x"));
        assertEquals(Optional.empty(), dlq.take(null));
        assertEquals(List.of(), dlq.list());
    }

    @Test
    @Timeout(60)
    @DisplayName("R13: 16 threads taking the same entry at once: exactly one gets it")
    void concurrentTakesGetTheEntryOnce() throws Exception {
        int threads = 16;
        ExecutorService pool = Executors.newFixedThreadPool(threads);
        try {
            for (int round = 0; round < 200; round++) {
                String id = dlq.add(accepted("evt-" + round, round + 1L), "x", FailureType.TEMPORARY, 3, FAILED_AT).id();
                CountDownLatch ready = new CountDownLatch(threads);
                CountDownLatch go = new CountDownLatch(1);
                CountDownLatch done = new CountDownLatch(threads);
                AtomicInteger winners = new AtomicInteger();
                for (int t = 0; t < threads; t++) {
                    pool.execute(() -> {
                        ready.countDown();
                        try {
                            go.await();
                            if (dlq.take(id).isPresent()) {
                                winners.incrementAndGet();
                            }
                        } catch (InterruptedException e) {
                            Thread.currentThread().interrupt();
                        } finally {
                            done.countDown();
                        }
                    });
                }
                assertTrue(ready.await(10, TimeUnit.SECONDS));
                go.countDown();
                assertTrue(done.await(10, TimeUnit.SECONDS));
                assertEquals(1, winners.get(), "round " + round);
            }
        } finally {
            pool.shutdownNow();
        }
    }
}
