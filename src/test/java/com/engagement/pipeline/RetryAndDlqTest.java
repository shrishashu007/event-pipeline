package com.engagement.pipeline;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.engagement.pipeline.dlq.DeadLetter;
import com.engagement.pipeline.dlq.DeadLetterQueue;
import com.engagement.pipeline.dlq.FailureType;
import com.engagement.pipeline.model.Channel;
import com.engagement.pipeline.model.EngagementEvent;
import com.engagement.pipeline.model.StoredRecord;
import com.engagement.pipeline.model.TenantConfig;
import com.engagement.pipeline.processing.EnrichingEventProcessor;
import com.engagement.pipeline.processing.EventProcessor;
import com.engagement.pipeline.processing.FailureSimulator;
import com.engagement.pipeline.processing.InMemoryTenantDirectory;
import com.engagement.pipeline.processing.Outcome;
import com.engagement.pipeline.processing.ProcessingResult;
import com.engagement.pipeline.retry.ManualRetryTimer;
import com.engagement.pipeline.retry.RetryPolicy;
import com.engagement.pipeline.retry.RetryTimer;
import com.engagement.pipeline.retry.ScheduledRetryTimer;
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
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

@Timeout(30)
class RetryAndDlqTest {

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

    private EventPipeline pipeline(int workers, RetryTimer timer, EventProcessor processor) {
        return pipeline(workers, timer, processor, RetryPolicy.defaults(new Random(7)));
    }

    private EventPipeline pipeline(int workers, RetryTimer timer, EventProcessor processor, RetryPolicy policy) {
        ExecutorService pool = Executors.newFixedThreadPool(workers);
        pools.add(pool);
        return new EventPipeline(pool, timer, processor, policy, deadLetters, stats, Clock.fixed(NOW, ZoneOffset.UTC), 1_000);
    }

    private static EngagementEvent event(String tenantId, String customerId, String eventId) {
        return new EngagementEvent(eventId, tenantId, customerId, Channel.CHAT, "payload " + eventId, Instant.EPOCH);
    }

    private static EngagementEvent event(String customerId, String eventId) {
        return event("acme", customerId, eventId);
    }

    private List<String> storedIds(String customerId) {
        return store.findByCustomer("acme", customerId).stream().map(r -> r.event().eventId()).toList();
    }

    private static void awaitIdle(EventPipeline pipeline) throws InterruptedException {
        assertTrue(Waits.until(() -> pipeline.pendingCount() == 0, WAIT), "work did not finish");
    }

    /** Fails the named event's first {@code failures} attempts as temporary failures, then processes normally. */
    private static EventProcessor failFirst(String eventId, int failures, EventProcessor delegate) {
        return (event, attempt) -> event.event().eventId().equals(eventId) && attempt <= failures
                ? ProcessingResult.temporaryFailure("flaky dependency")
                : delegate.process(event, attempt);
    }

    private static boolean between(Duration wait, long fromMillis, long toMillis) {
        return wait.compareTo(Duration.ofMillis(fromMillis)) >= 0 && wait.compareTo(Duration.ofMillis(toMillis)) < 0;
    }

    @Test
    @DisplayName("R1: an event that fails once is retried and stored once, with 2 attempts")
    void retriesATemporaryFailure() throws Exception {
        ManualRetryTimer timer = ManualRetryTimer.immediate();
        EventPipeline pipeline = pipeline(2, timer, failFirst("evt-1", 1, enriching));

        pipeline.submit(event("cust-42", "evt-1"));
        awaitIdle(pipeline);

        List<StoredRecord> records = store.findByCustomer("acme", "cust-42");
        assertEquals(1, records.size());
        assertEquals(2, records.get(0).attempts());
        assertEquals(List.of(), deadLetters.list());
        assertEquals(1, timer.waits().size());
        assertTrue(between(timer.waits().get(0), 200, 240), "" + timer.waits());
    }

    @Test
    @DisplayName("R1, R2: with the real timer, retries run after their waits")
    void realTimerRunsRetries() throws Exception {
        ScheduledExecutorService scheduler = Executors.newSingleThreadScheduledExecutor();
        pools.add(scheduler);
        RetryPolicy shortWaits = new RetryPolicy(3, Duration.ofMillis(20), 0, new Random(7));
        EventPipeline pipeline = pipeline(
                2, new ScheduledRetryTimer(scheduler), failFirst("evt-1", 2, enriching), shortWaits);

        long start = System.nanoTime();
        pipeline.submit(event("cust-42", "evt-1"));
        awaitIdle(pipeline);
        Duration elapsed = Duration.ofNanos(System.nanoTime() - start);

        assertEquals(3, store.findByCustomer("acme", "cust-42").get(0).attempts());
        assertTrue(elapsed.compareTo(Duration.ofMillis(60)) >= 0, "waited 20 + 40 ms, took " + elapsed);
    }

    @Test
    @DisplayName("R3: after 3 temporary failures there is no fourth attempt, and the event goes to the DLQ")
    void givesUpAfterThreeAttempts() throws Exception {
        ManualRetryTimer timer = ManualRetryTimer.immediate();
        List<Integer> attempts = new CopyOnWriteArrayList<>();
        EventPipeline pipeline = pipeline(2, timer, (event, attempt) -> {
            attempts.add(attempt);
            return ProcessingResult.temporaryFailure("dependency is down");
        });

        pipeline.submit(event("cust-42", "evt-1"));
        awaitIdle(pipeline);

        assertEquals(List.of(1, 2, 3), attempts);
        List<DeadLetter> entries = deadLetters.list();
        assertEquals(1, entries.size());
        assertEquals(FailureType.TEMPORARY, entries.get(0).failureType());
        assertEquals(3, entries.get(0).attempts());
        assertEquals(2, timer.waits().size());
        assertTrue(between(timer.waits().get(0), 200, 240), "" + timer.waits());
        assertTrue(between(timer.waits().get(1), 400, 480), "" + timer.waits());
    }

    @Test
    @DisplayName("R4: while A1 waits to retry, A2 doesn't start, and the only worker runs B1")
    void waitingDoesNotHoldAWorker() throws Exception {
        ManualRetryTimer timer = ManualRetryTimer.holding();
        List<String> started = new CopyOnWriteArrayList<>();
        EventPipeline pipeline = pipeline(1, timer, (event, attempt) -> {
            started.add(event.event().eventId() + "#" + attempt);
            return failFirst("A1", 1, enriching).process(event, attempt);
        });

        pipeline.submit(event("cust-A", "A1"));
        pipeline.submit(event("cust-A", "A2"));
        pipeline.submit(event("cust-B", "B1"));

        // A1 has failed and is waiting, and B1 has finished, all on the single worker.
        boolean bRanDuringTheWait = Waits.until(
                () -> timer.heldCount() == 1 && storedIds("cust-B").equals(List.of("B1")), WAIT);
        assertTrue(bRanDuringTheWait, "B1 must run while A1 waits; started: " + started);
        assertEquals(List.of("A1#1", "B1#1"), started, "A2 must not start while A1 waits");
        assertEquals(List.of(), storedIds("cust-A"));

        timer.runHeld();
        awaitIdle(pipeline);
        assertEquals(List.of("A1", "A2"), storedIds("cust-A"));
        assertEquals(List.of("A1#1", "B1#1", "A1#2", "A2#1"), started);
    }

    @Test
    @DisplayName("R5: an exception is a temporary failure and is retried")
    void exceptionIsRetried() throws Exception {
        EventPipeline pipeline = pipeline(2, ManualRetryTimer.immediate(), (event, attempt) -> {
            if (attempt == 1) {
                throw new IllegalStateException("bug on first try");
            }
            return enriching.process(event, attempt);
        });

        pipeline.submit(event("cust-42", "evt-1"));
        awaitIdle(pipeline);

        assertEquals(2, store.findByCustomer("acme", "cust-42").get(0).attempts());
        assertEquals(List.of(), deadLetters.list());
    }

    @Test
    @DisplayName("R6: saved, then failed: the retry finds its own record as ALREADY_SAVED, and there is one record")
    void retryAfterSavingFindsItsOwnRecord() throws Exception {
        List<Outcome> outcomes = new CopyOnWriteArrayList<>();
        EventPipeline pipeline = pipeline(2, ManualRetryTimer.immediate(), (event, attempt) -> {
            ProcessingResult result = enriching.process(event, attempt);
            outcomes.add(result.outcome());
            if (attempt == 1) {
                throw new IllegalStateException("crashed after saving");
            }
            return result;
        });

        pipeline.submit(event("cust-42", "evt-1"));
        awaitIdle(pipeline);

        assertEquals(List.of(Outcome.SAVED, Outcome.ALREADY_SAVED), outcomes);
        List<StoredRecord> records = store.findByCustomer("acme", "cust-42");
        assertEquals(1, records.size());
        assertEquals(1, records.get(0).attempts(), "the record from the attempt that saved it");
        assertEquals(List.of(), deadLetters.list());
    }

    @Test
    @DisplayName("R8: a customer set to always fail reaches the DLQ after 3 attempts; another customer is stored")
    void alwaysFailingCustomerReachesTheDlq() throws Exception {
        FailureSimulator simulator = new FailureSimulator(enriching, 0.0, new Random(1));
        simulator.alwaysFail("acme", "cust-bad");
        EventPipeline pipeline = pipeline(2, ManualRetryTimer.immediate(), simulator);

        pipeline.submit(event("cust-bad", "evt-1"));
        pipeline.submit(event("cust-ok", "evt-2"));
        awaitIdle(pipeline);

        List<DeadLetter> entries = deadLetters.list();
        assertEquals(1, entries.size());
        assertEquals("evt-1", entries.get(0).event().event().eventId());
        assertEquals(3, entries.get(0).attempts());
        assertEquals(FailureType.TEMPORARY, entries.get(0).failureType());
        assertEquals(List.of("evt-2"), storedIds("cust-ok"));
        assertEquals(List.of(), storedIds("cust-bad"));
    }

    @Test
    @DisplayName("R8: switching a customer off while their event waits lets the next attempt succeed")
    void switchingOffDuringTheWait() throws Exception {
        ManualRetryTimer timer = ManualRetryTimer.holding();
        FailureSimulator simulator = new FailureSimulator(enriching, 0.0, new Random(1));
        simulator.alwaysFail("acme", "cust-bad");
        EventPipeline pipeline = pipeline(2, timer, simulator);

        pipeline.submit(event("cust-bad", "evt-1"));
        assertTrue(Waits.until(() -> timer.heldCount() == 1, WAIT));
        simulator.stopFailing("acme", "cust-bad");
        timer.runHeld();
        awaitIdle(pipeline);

        assertEquals(2, store.findByCustomer("acme", "cust-bad").get(0).attempts());
        assertEquals(List.of(), deadLetters.list());
    }

    @Test
    @DisplayName("R9: a permanent failure goes to the DLQ after one attempt, with no retry")
    void permanentFailureIsNotRetried() throws Exception {
        ManualRetryTimer timer = ManualRetryTimer.immediate();
        EventPipeline pipeline = pipeline(2, timer, enriching);

        pipeline.submit(event("nobody", "cust-42", "evt-1"));
        awaitIdle(pipeline);

        List<DeadLetter> entries = deadLetters.list();
        assertEquals(1, entries.size());
        assertEquals(FailureType.PERMANENT, entries.get(0).failureType());
        assertEquals(1, entries.get(0).attempts());
        assertEquals(List.of(), timer.waits());
    }

    @Test
    @DisplayName("R10: a DLQ entry has every field; entries are listed oldest first; empty at the start")
    void deadLetterHasEveryField() throws Exception {
        EventPipeline pipeline = pipeline(2, ManualRetryTimer.immediate(), enriching);
        assertEquals(List.of(), deadLetters.list());

        EngagementEvent first = event("nobody", "cust-1", "evt-1");
        long sequence = pipeline.submit(first).sequence();
        awaitIdle(pipeline);
        pipeline.submit(event("nobody", "cust-2", "evt-2"));
        awaitIdle(pipeline);

        List<DeadLetter> entries = deadLetters.list();
        assertEquals(List.of("evt-1", "evt-2"), entries.stream().map(d -> d.event().event().eventId()).toList());
        DeadLetter entry = entries.get(0);
        assertEquals("dlq-1", entry.id());
        assertEquals(first, entry.event().event());
        assertEquals(sequence, entry.event().sequence());
        assertEquals("Unknown tenant: nobody", entry.reason());
        assertEquals(FailureType.PERMANENT, entry.failureType());
        assertEquals(1, entry.attempts());
        assertEquals(NOW, entry.failedAt());
    }

    @Test
    @DisplayName("R11: once A1 is in the DLQ, A2 and A3 run without waiting for a replay")
    void laneContinuesAfterTheDlq() throws Exception {
        EventPipeline pipeline = pipeline(2, ManualRetryTimer.immediate(), (event, attempt) ->
                event.event().eventId().equals("A1")
                        ? ProcessingResult.temporaryFailure("always fails")
                        : enriching.process(event, attempt));

        pipeline.submit(event("cust-A", "A1"));
        pipeline.submit(event("cust-A", "A2"));
        pipeline.submit(event("cust-A", "A3"));
        awaitIdle(pipeline);

        assertEquals(List.of("A2", "A3"), storedIds("cust-A"));
        assertEquals(List.of("A1"), deadLetters.list().stream().map(d -> d.event().event().eventId()).toList());
        assertEquals(0, pipeline.openLaneCount());
    }
}
