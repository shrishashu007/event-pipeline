package com.engagement.pipeline;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.engagement.pipeline.demo.LoadGenerator;
import com.engagement.pipeline.demo.LoadResult;
import com.engagement.pipeline.dlq.DeadLetterQueue;
import com.engagement.pipeline.model.Channel;
import com.engagement.pipeline.model.EngagementEvent;
import com.engagement.pipeline.model.TenantConfig;
import com.engagement.pipeline.processing.EnrichingEventProcessor;
import com.engagement.pipeline.processing.FailureSimulator;
import com.engagement.pipeline.processing.InMemoryTenantDirectory;
import com.engagement.pipeline.retry.RetryPolicy;
import com.engagement.pipeline.retry.ScheduledRetryTimer;
import com.engagement.pipeline.stats.PipelineStats;
import com.engagement.pipeline.stats.StatsSnapshot;
import com.engagement.pipeline.store.InMemoryEventStore;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.Map;
import java.util.Random;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

class StatsInvariantTest {

    private final ExecutorService workers = Executors.newFixedThreadPool(4);
    private final ScheduledExecutorService timer = Executors.newSingleThreadScheduledExecutor();

    @AfterEach
    void stopPools() {
        workers.shutdownNow();
        timer.shutdownNow();
    }

    @Test
    @Timeout(60)
    @DisplayName("R8, R9: after a load test with duplicates, retries and DLQ events, the stats add up exactly")
    void statsAddUpAfterALoadTest() throws Exception {
        InMemoryEventStore store = new InMemoryEventStore();
        FailureSimulator simulator = new FailureSimulator(
                new EnrichingEventProcessor(
                        new InMemoryTenantDirectory(Map.of("acme", new TenantConfig("PRO", "eu-west"))), store),
                FailureSimulator.DEFAULT_FIRST_ATTEMPT_FAILURE_RATE, new Random(42));
        simulator.alwaysFail("acme", "bad-1");
        simulator.alwaysFail("acme", "bad-2");
        DeadLetterQueue deadLetters = new DeadLetterQueue();
        EventPipeline pipeline = new EventPipeline(workers, new ScheduledRetryTimer(timer), simulator,
                new RetryPolicy(3, Duration.ofMillis(5), 0.2, new Random(7)), deadLetters,
                new PipelineStats(Clock.systemUTC(), Duration.ofSeconds(60)), Clock.systemUTC(), 10_000);

        LoadResult load = new LoadGenerator(pipeline::submit, "acme", new Random(7), Clock.systemUTC())
                .run(1_000, 50, 5);
        for (int i = 0; i < 10; i++) {
            pipeline.submit(new EngagementEvent(
                    "bad-evt-" + i, "acme", "bad-" + (i % 2 + 1), Channel.VOICE, "always fails", Instant.now()));
        }
        assertTrue(Waits.until(() -> pipeline.pendingCount() == 0, Duration.ofSeconds(30)), "work did not finish");

        StatsSnapshot s = pipeline.stats();
        assertEquals(new LoadResult(1_050, 0), load);
        assertEquals(1_060, s.accepted());
        assertEquals(1_000, s.processed());
        assertEquals(50, s.duplicates());
        assertEquals(0, s.queued());
        assertEquals(0, s.inFlight());
        assertEquals(10, s.deadLettered());
        assertEquals(10, s.dlqSize());
        assertTrue(s.retried() >= 20, "2 retries per always-failing event, plus simulated first-attempt failures: "
                + s.retried());
        assertTrue(s.addsUp(), "accepted = processed + duplicates + queued + inFlight + dlqSize: " + s);
    }
}
