package com.engagement.pipeline.stats;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.engagement.pipeline.EventPipeline;
import com.engagement.pipeline.ReplayResult;
import com.engagement.pipeline.dlq.DeadLetterQueue;
import com.engagement.pipeline.model.Channel;
import com.engagement.pipeline.model.EngagementEvent;
import com.engagement.pipeline.model.TenantConfig;
import com.engagement.pipeline.processing.EnrichingEventProcessor;
import com.engagement.pipeline.processing.EventProcessor;
import com.engagement.pipeline.processing.InMemoryTenantDirectory;
import com.engagement.pipeline.processing.ProcessingResult;
import com.engagement.pipeline.retry.ManualRetryTimer;
import com.engagement.pipeline.retry.RetryPolicy;
import com.engagement.pipeline.store.InMemoryEventStore;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.BooleanSupplier;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

@Timeout(30)
class PipelineStatsTest {

    private final InMemoryEventStore store = new InMemoryEventStore();
    private final EventProcessor enriching = new EnrichingEventProcessor(
            new InMemoryTenantDirectory(Map.of("acme", new TenantConfig("PRO", "eu-west"))), store);
    private final DeadLetterQueue deadLetters = new DeadLetterQueue();
    private final PipelineStats stats = new PipelineStats(Clock.systemUTC(), Duration.ofSeconds(60));
    private final List<ExecutorService> pools = new ArrayList<>();

    @AfterEach
    void stopPools() {
        pools.forEach(ExecutorService::shutdownNow);
    }

    private EventPipeline pipeline(EventProcessor processor) {
        ExecutorService pool = Executors.newFixedThreadPool(2);
        pools.add(pool);
        return new EventPipeline(pool, ManualRetryTimer.immediate(), processor,
                RetryPolicy.defaults(new Random(7)), deadLetters, stats, Clock.systemUTC(), 100);
    }

    private static EngagementEvent event(String eventId, Channel channel) {
        return new EngagementEvent(eventId, "acme", "cust-42", channel, "hi", Instant.EPOCH);
    }

    private static void awaitIdle(EventPipeline pipeline) throws InterruptedException {
        long deadline = System.nanoTime() + Duration.ofSeconds(10).toNanos();
        BooleanSupplier idle = () -> pipeline.pendingCount() == 0;
        while (!idle.getAsBoolean()) {
            assertTrue(System.nanoTime() < deadline, "work did not finish");
            Thread.sleep(2);
        }
    }

    @Test
    @DisplayName("R6, R8: a new pipeline has every number at zero, including throughput for each channel")
    void startsAtZero() {
        StatsSnapshot snapshot = pipeline(enriching).stats();

        assertEquals(new StatsSnapshot(0, 0, 0, 0, 0, 0, 0, 0,
                Map.of(Channel.CHAT, 0.0, Channel.EMAIL, 0.0, Channel.VOICE, 0.0)), snapshot);
    }

    @Test
    @DisplayName("R10: a resent event adds 1 to duplicates, and both count as accepted")
    void duplicateIsCounted() throws Exception {
        EventPipeline pipeline = pipeline(enriching);

        pipeline.submit(event("evt-1", Channel.CHAT));
        pipeline.submit(event("evt-1", Channel.CHAT));
        awaitIdle(pipeline);

        StatsSnapshot s = pipeline.stats();
        assertEquals(2, s.accepted());
        assertEquals(1, s.processed());
        assertEquals(1, s.duplicates());
        assertTrue(s.addsUp());
    }

    @Test
    @DisplayName("R10: each retry adds 1 to retried; a stored event counts once in processed")
    void retriesAreCounted() throws Exception {
        EventPipeline pipeline = pipeline((event, attempt) -> attempt < 3
                ? ProcessingResult.temporaryFailure("flaky")
                : enriching.process(event, attempt));

        pipeline.submit(event("evt-1", Channel.EMAIL));
        awaitIdle(pipeline);

        StatsSnapshot s = pipeline.stats();
        assertEquals(2, s.retried());
        assertEquals(1, s.processed());
        assertTrue(s.addsUp());
    }

    @Test
    @DisplayName("R10: an event that finds its own record after an error counts once in processed, not as a duplicate")
    void alreadySavedCountsOnce() throws Exception {
        EventPipeline pipeline = pipeline((event, attempt) -> {
            ProcessingResult result = enriching.process(event, attempt);
            if (attempt == 1) {
                throw new IllegalStateException("crashed after saving");
            }
            return result;
        });

        pipeline.submit(event("evt-1", Channel.VOICE));
        awaitIdle(pipeline);

        StatsSnapshot s = pipeline.stats();
        assertEquals(1, s.processed());
        assertEquals(0, s.duplicates());
        assertEquals(1, s.retried());
        assertTrue(s.addsUp());
    }

    @Test
    @DisplayName("R10: a replay isn't accepted again; deadLettered stays while dlqSize drops")
    void replayMovesFromDlqToQueued() throws Exception {
        AtomicBoolean fixed = new AtomicBoolean(false);
        EventPipeline pipeline = pipeline((event, attempt) -> fixed.get()
                ? enriching.process(event, attempt)
                : ProcessingResult.temporaryFailure("down"));

        pipeline.submit(event("evt-1", Channel.CHAT));
        awaitIdle(pipeline);
        StatsSnapshot failed = pipeline.stats();
        assertEquals(1, failed.deadLettered());
        assertEquals(1, failed.dlqSize());
        assertTrue(failed.addsUp());

        fixed.set(true);
        assertEquals(ReplayResult.REPLAYED, pipeline.replay("dlq-1"));
        awaitIdle(pipeline);

        StatsSnapshot replayed = pipeline.stats();
        assertEquals(1, replayed.accepted(), "a replay isn't a new acceptance");
        assertEquals(1, replayed.deadLettered(), "never goes down");
        assertEquals(0, replayed.dlqSize());
        assertEquals(1, replayed.processed());
        assertTrue(replayed.addsUp());
    }

    @Test
    @DisplayName("R7: only new records count towards throughput, per channel")
    void throughputCountsNewRecords() throws Exception {
        EventPipeline pipeline = pipeline(enriching);

        pipeline.submit(event("evt-1", Channel.CHAT));
        pipeline.submit(event("evt-1", Channel.CHAT)); // duplicate: not a new record
        pipeline.submit(event("evt-2", Channel.EMAIL));
        awaitIdle(pipeline);

        Map<Channel, Double> rates = pipeline.stats().throughputPerSecond();
        assertTrue(rates.get(Channel.CHAT) > 0);
        assertEquals(rates.get(Channel.CHAT), rates.get(Channel.EMAIL), 1e-9, "one new record each");
        assertEquals(0.0, rates.get(Channel.VOICE));
    }
}
