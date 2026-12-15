package com.engagement.pipeline;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.engagement.pipeline.SubmitResult.Status;
import com.engagement.pipeline.dlq.DeadLetter;
import com.engagement.pipeline.dlq.DeadLetterQueue;
import com.engagement.pipeline.dlq.FailureType;
import com.engagement.pipeline.model.AcceptedEvent;
import com.engagement.pipeline.model.Channel;
import com.engagement.pipeline.model.EngagementEvent;
import com.engagement.pipeline.model.TenantConfig;
import com.engagement.pipeline.processing.EnrichingEventProcessor;
import com.engagement.pipeline.processing.EventProcessor;
import com.engagement.pipeline.processing.InMemoryTenantDirectory;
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
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

@Timeout(30)
class ShutdownTest {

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

    private EventPipeline pipeline(int workers, RetryTimer timer, EventProcessor processor, RetryPolicy policy) {
        ExecutorService pool = Executors.newFixedThreadPool(workers);
        pools.add(pool);
        return new EventPipeline(pool, timer, processor, policy, deadLetters, stats, Clock.fixed(NOW, ZoneOffset.UTC), 100);
    }

    private static EngagementEvent event(String customerId, String eventId) {
        return new EngagementEvent(eventId, "acme", customerId, Channel.CHAT, "payload " + eventId, Instant.EPOCH);
    }

    private List<String> storedIds(String customerId) {
        return store.findByCustomer("acme", customerId).stream().map(r -> r.event().eventId()).toList();
    }

    private DeadLetter deadLetter(String eventId) {
        return deadLetters.add(new AcceptedEvent(event("cust-old", eventId), 99),
                "failed earlier", FailureType.TEMPORARY, 3, NOW);
    }

    @Test
    @DisplayName("R16: once shutdown has started, submit and replay get SHUTTING_DOWN, and the DLQ entry stays")
    void refusesNewWork() throws Exception {
        EventPipeline pipeline = pipeline(
                2, ManualRetryTimer.immediate(), enriching, RetryPolicy.defaults(new Random(7)));
        DeadLetter entry = deadLetter("evt-old");

        ShutdownReport report = pipeline.shutdown(Duration.ofSeconds(1));

        assertTrue(report.completed());
        assertEquals(Status.SHUTTING_DOWN, pipeline.submit(event("cust-42", "evt-1")).status());
        assertEquals(ReplayResult.SHUTTING_DOWN, pipeline.replay(entry.id()));
        assertEquals(List.of(entry), deadLetters.list());
        assertEquals(List.of(), storedIds("cust-42"));
    }

    @Test
    @DisplayName("R17: shutdown waits for pending events, including a retry, in order, and returns when they finish")
    void finishesPendingWorkFirst() throws Exception {
        ScheduledExecutorService scheduler = Executors.newSingleThreadScheduledExecutor();
        pools.add(scheduler);
        EventProcessor failA1Once = (event, attempt) -> event.event().eventId().equals("A1") && attempt == 1
                ? ProcessingResult.temporaryFailure("flaky dependency")
                : enriching.process(event, attempt);
        EventPipeline pipeline = pipeline(2, new ScheduledRetryTimer(scheduler), failA1Once,
                new RetryPolicy(3, Duration.ofMillis(100), 0.2, new Random(7)));

        pipeline.submit(event("cust-A", "A1"));
        pipeline.submit(event("cust-A", "A2"));
        pipeline.submit(event("cust-B", "B1"));
        long start = System.nanoTime();
        ShutdownReport report = pipeline.shutdown(Duration.ofSeconds(10));
        Duration took = Duration.ofNanos(System.nanoTime() - start);

        assertTrue(report.completed());
        assertEquals(List.of(), report.unfinished());
        assertEquals(List.of("A1", "A2"), storedIds("cust-A"));
        assertEquals(List.of("B1"), storedIds("cust-B"));
        assertEquals(2, store.findByCustomer("acme", "cust-A").get(0).attempts(), "A1's retry ran before returning");
        assertTrue(took.compareTo(Duration.ofSeconds(5)) < 0, "returned when the work finished, took " + took);
    }

    @Test
    @DisplayName("R18: at the time limit, shutdown returns and reports unfinished events and the DLQ entries")
    void reportsWhatIsLeftAtTheTimeLimit() throws Exception {
        CountDownLatch release = new CountDownLatch(1);
        CountDownLatch started = new CountDownLatch(1);
        EventPipeline pipeline = pipeline(1, ManualRetryTimer.immediate(), (event, attempt) -> {
            started.countDown();
            release.await(20, TimeUnit.SECONDS);
            return enriching.process(event, attempt);
        }, RetryPolicy.defaults(new Random(7)));
        DeadLetter entry = deadLetter("evt-old");

        try {
            pipeline.submit(event("cust-42", "evt-1"));
            pipeline.submit(event("cust-42", "evt-2"));
            assertTrue(started.await(5, TimeUnit.SECONDS));

            ShutdownReport report = pipeline.shutdown(Duration.ofMillis(200));

            assertFalse(report.completed());
            assertEquals(List.of("evt-1", "evt-2"),
                    report.unfinished().stream().map(e -> e.event().eventId()).toList());
            assertEquals(List.of(entry), report.deadLetters());
        } finally {
            release.countDown();
        }
    }
}
