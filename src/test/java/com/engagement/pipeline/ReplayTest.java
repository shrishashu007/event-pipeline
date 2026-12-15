package com.engagement.pipeline;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.engagement.pipeline.dlq.DeadLetter;
import com.engagement.pipeline.dlq.DeadLetterQueue;
import com.engagement.pipeline.dlq.FailureType;
import com.engagement.pipeline.model.AcceptedEvent;
import com.engagement.pipeline.model.Channel;
import com.engagement.pipeline.model.EngagementEvent;
import com.engagement.pipeline.model.StoredRecord;
import com.engagement.pipeline.model.TenantConfig;
import com.engagement.pipeline.processing.EnrichingEventProcessor;
import com.engagement.pipeline.processing.EventProcessor;
import com.engagement.pipeline.processing.InMemoryTenantDirectory;
import com.engagement.pipeline.processing.ProcessingResult;
import com.engagement.pipeline.retry.ManualRetryTimer;
import com.engagement.pipeline.retry.RetryPolicy;
import com.engagement.pipeline.stats.PipelineStats;
import com.engagement.pipeline.store.InMemoryEventStore;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

@Timeout(60)
class ReplayTest {

    private static final Duration WAIT = Duration.ofSeconds(10);
    private static final Instant NOW = Instant.parse("2026-12-14T10:15:31Z");
    private static final TenantConfig CONFIG = new TenantConfig("PRO", "eu-west");

    private final InMemoryEventStore store = new InMemoryEventStore();
    private final EventProcessor enriching =
            new EnrichingEventProcessor(new InMemoryTenantDirectory(Map.of("acme", CONFIG)), store);
    private final DeadLetterQueue deadLetters = new DeadLetterQueue();
    private final PipelineStats stats = new PipelineStats(Clock.systemUTC(), Duration.ofSeconds(60));
    private final List<ExecutorService> pools = new ArrayList<>();

    @AfterEach
    void stopPools() {
        pools.forEach(ExecutorService::shutdownNow);
    }

    private ExecutorService pool(int threads) {
        ExecutorService pool = Executors.newFixedThreadPool(threads);
        pools.add(pool);
        return pool;
    }

    private EventPipeline pipeline(EventProcessor processor, int maxPending) {
        return new EventPipeline(pool(2), ManualRetryTimer.immediate(), processor,
                RetryPolicy.defaults(new Random(7)), deadLetters, stats, Clock.fixed(NOW, ZoneOffset.UTC), maxPending);
    }

    private static EngagementEvent event(String customerId, String eventId) {
        return new EngagementEvent(eventId, "acme", customerId, Channel.CHAT, "payload " + eventId, Instant.EPOCH);
    }

    private List<String> storedIds(String customerId) {
        return store.findByCustomer("acme", customerId).stream().map(r -> r.event().eventId()).toList();
    }

    private static void awaitIdle(EventPipeline pipeline) throws InterruptedException {
        assertTrue(Waits.until(() -> pipeline.pendingCount() == 0, WAIT), "work did not finish");
    }

    /** Puts an entry straight into the DLQ, as if the event had failed earlier. */
    private DeadLetter deadLetter(String customerId, String eventId, long sequence) {
        return deadLetters.add(new AcceptedEvent(event(customerId, eventId), sequence),
                "failed earlier", FailureType.TEMPORARY, 3, NOW);
    }

    @Test
    @DisplayName("R12: a replayed event leaves the DLQ, runs after the lane's other events, and keeps its sequence")
    void replayRunsLateWithItsOriginalSequence() throws Exception {
        AtomicBoolean fixed = new AtomicBoolean(false);
        EventPipeline pipeline = pipeline((event, attempt) ->
                !fixed.get() && event.event().eventId().equals("A1")
                        ? ProcessingResult.temporaryFailure("dependency is down")
                        : enriching.process(event, attempt), 100);

        long a1 = pipeline.submit(event("cust-42", "A1")).sequence();
        long a2 = pipeline.submit(event("cust-42", "A2")).sequence();
        long a3 = pipeline.submit(event("cust-42", "A3")).sequence();
        awaitIdle(pipeline);
        String id = deadLetters.list().get(0).id();

        fixed.set(true);
        assertEquals(ReplayResult.REPLAYED, pipeline.replay(id));
        assertEquals(List.of(), deadLetters.list(), "the entry left the DLQ");
        awaitIdle(pipeline);

        List<StoredRecord> records = store.findByCustomer("acme", "cust-42");
        assertEquals(List.of("A2", "A3", "A1"), storedIds("cust-42"));
        assertEquals(List.of(a2, a3, a1), records.stream().map(StoredRecord::sequence).toList());
        assertEquals(1, records.get(2).attempts(), "attempts start again after a replay");
    }

    @Test
    @DisplayName("R12: a replayed event waits behind the customer's queued events")
    void replayJoinsTheBackOfAnOpenLane() throws Exception {
        CountDownLatch release = new CountDownLatch(1);
        CountDownLatch started = new CountDownLatch(1);
        EventPipeline pipeline = pipeline((event, attempt) -> {
            if (event.event().eventId().equals("A2")) {
                started.countDown();
                release.await(10, TimeUnit.SECONDS);
            }
            return enriching.process(event, attempt);
        }, 100);
        String id = deadLetter("cust-42", "A1", 1).id();

        pipeline.submit(event("cust-42", "A2"));
        pipeline.submit(event("cust-42", "A3"));
        assertTrue(started.await(5, TimeUnit.SECONDS));
        assertEquals(ReplayResult.REPLAYED, pipeline.replay(id));
        release.countDown();
        awaitIdle(pipeline);

        assertEquals(List.of("A2", "A3", "A1"), storedIds("cust-42"));
    }

    @Test
    @DisplayName("R13: 16 simultaneous replays of one entry: one REPLAYED, the rest NOT_FOUND, the event runs once")
    void simultaneousReplaysRunTheEventOnce() throws Exception {
        int threads = 16;
        int rounds = 100;
        AtomicInteger processed = new AtomicInteger();
        EventPipeline pipeline = pipeline((event, attempt) -> {
            processed.incrementAndGet();
            return enriching.process(event, attempt);
        }, 10_000);
        ExecutorService operators = pool(threads);

        for (int round = 0; round < rounds; round++) {
            String id = deadLetter("cust-" + round, "evt-" + round, round + 1L).id();
            CountDownLatch ready = new CountDownLatch(threads);
            CountDownLatch go = new CountDownLatch(1);
            CountDownLatch done = new CountDownLatch(threads);
            List<ReplayResult> results = new CopyOnWriteArrayList<>();
            for (int t = 0; t < threads; t++) {
                operators.execute(() -> {
                    ready.countDown();
                    try {
                        go.await();
                        results.add(pipeline.replay(id));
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

            assertEquals(1, results.stream().filter(r -> r == ReplayResult.REPLAYED).count(), "round " + round);
            assertEquals(threads - 1, results.stream().filter(r -> r == ReplayResult.NOT_FOUND).count());
        }
        awaitIdle(pipeline);

        assertEquals(rounds, processed.get(), "each replayed event ran once");
        assertEquals(List.of(), deadLetters.list());
    }

    @Test
    @DisplayName("R13: an unknown or already replayed id gets NOT_FOUND")
    void unknownIdIsNotFound() throws Exception {
        EventPipeline pipeline = pipeline(enriching, 100);
        String id = deadLetter("cust-42", "evt-1", 1).id();

        assertEquals(ReplayResult.NOT_FOUND, pipeline.replay("dlq-999"));
        assertEquals(ReplayResult.NOT_FOUND, pipeline.replay("not-an-id"));
        assertEquals(ReplayResult.REPLAYED, pipeline.replay(id));
        assertEquals(ReplayResult.NOT_FOUND, pipeline.replay(id));
        awaitIdle(pipeline);
        assertEquals(List.of("evt-1"), storedIds("cust-42"));
    }

    @Test
    @DisplayName("R14: a replayed event that fails 3 more times returns to the DLQ as a new entry")
    void replayThatFailsAgainReturnsToTheDlq() throws Exception {
        EventPipeline pipeline = pipeline((event, attempt) -> ProcessingResult.temporaryFailure("still down"), 100);

        long sequence = pipeline.submit(event("cust-42", "evt-1")).sequence();
        awaitIdle(pipeline);
        assertEquals(ReplayResult.REPLAYED, pipeline.replay("dlq-1"));
        awaitIdle(pipeline);

        List<DeadLetter> entries = deadLetters.list();
        assertEquals(1, entries.size());
        assertEquals("dlq-2", entries.get(0).id());
        assertEquals(3, entries.get(0).attempts());
        assertEquals(sequence, entries.get(0).event().sequence());
    }

    @Test
    @DisplayName("R15: at the pending limit a replay gets FULL and the entry stays in the DLQ")
    void replayWhenFullKeepsTheEntry() throws Exception {
        CountDownLatch release = new CountDownLatch(1);
        CountDownLatch started = new CountDownLatch(1);
        EventPipeline pipeline = pipeline((event, attempt) -> {
            started.countDown();
            release.await(10, TimeUnit.SECONDS);
            return enriching.process(event, attempt);
        }, 1);
        String id = deadLetter("cust-1", "evt-old", 1).id();

        pipeline.submit(event("cust-2", "evt-busy"));
        assertTrue(started.await(5, TimeUnit.SECONDS));

        assertEquals(ReplayResult.FULL, pipeline.replay(id));
        assertEquals(List.of(id), deadLetters.list().stream().map(DeadLetter::id).toList());

        release.countDown();
        awaitIdle(pipeline);
        assertEquals(ReplayResult.REPLAYED, pipeline.replay(id));
        awaitIdle(pipeline);
        assertEquals(List.of("evt-old"), storedIds("cust-1"));
    }
}
