package com.engagement.app.config;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.engagement.pipeline.EventPipeline;
import com.engagement.pipeline.SubmitResult;
import com.engagement.pipeline.dlq.DeadLetterQueue;
import com.engagement.pipeline.model.Channel;
import com.engagement.pipeline.model.EngagementEvent;
import com.engagement.pipeline.model.TenantConfig;
import com.engagement.pipeline.processing.EnrichingEventProcessor;
import com.engagement.pipeline.processing.EventProcessor;
import com.engagement.pipeline.processing.InMemoryTenantDirectory;
import com.engagement.pipeline.retry.RetryPolicy;
import com.engagement.pipeline.retry.ScheduledRetryTimer;
import com.engagement.pipeline.stats.PipelineStats;
import com.engagement.pipeline.store.InMemoryEventStore;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.Map;
import java.util.Random;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.LockSupport;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.springframework.context.SmartLifecycle;

@Timeout(30)
class PipelineLifecycleTest {

    private final InMemoryEventStore store = new InMemoryEventStore();
    private final EventProcessor enriching = new EnrichingEventProcessor(
            new InMemoryTenantDirectory(Map.of("acme", new TenantConfig("PRO", "eu-west"))), store);
    private final ExecutorService workers = Executors.newFixedThreadPool(2);
    private final ScheduledExecutorService timer = Executors.newSingleThreadScheduledExecutor();

    @AfterEach
    void stopPools() {
        workers.shutdownNow();
        timer.shutdownNow();
    }

    private EventPipeline pipeline(EventProcessor processor) {
        return new EventPipeline(workers, new ScheduledRetryTimer(timer), processor,
                RetryPolicy.defaults(new Random(7)), new DeadLetterQueue(),
                new PipelineStats(Clock.systemUTC(), Duration.ofSeconds(60)), Clock.systemUTC(), 1_000);
    }

    private static EngagementEvent event(String customerId, String eventId) {
        return new EngagementEvent(eventId, "acme", customerId, Channel.CHAT, "hi", Instant.EPOCH);
    }

    @Test
    @DisplayName("R18: stopping finishes pending events, then refuses new ones and stops both pools")
    void drainsThenStopsPools() {
        EventPipeline pipeline = pipeline((event, attempt) -> {
            LockSupport.parkNanos(TimeUnit.MILLISECONDS.toNanos(5)); // slow enough that work is pending at stop
            return enriching.process(event, attempt);
        });
        PipelineLifecycle lifecycle = new PipelineLifecycle(pipeline, workers, timer, Duration.ofSeconds(10));
        lifecycle.start();
        assertTrue(lifecycle.isRunning());
        for (int i = 0; i < 20; i++) {
            pipeline.submit(event("cust-" + (i % 4), "evt-" + i));
        }

        lifecycle.stop();

        int stored = 0;
        for (int c = 0; c < 4; c++) {
            stored += store.findByCustomer("acme", "cust-" + c).size();
        }
        assertEquals(20, stored, "every pending event finished before the pools stopped");
        assertEquals(SubmitResult.Status.SHUTTING_DOWN, pipeline.submit(event("cust-0", "evt-late")).status());
        assertTrue(workers.isShutdown());
        assertTrue(timer.isShutdown());
        assertFalse(lifecycle.isRunning());
    }

    @Test
    @DisplayName("R18: at the time limit, stopping still returns and stops the pools")
    void stopsAtTheTimeLimit() throws Exception {
        CountDownLatch started = new CountDownLatch(1);
        EventPipeline pipeline = pipeline((event, attempt) -> {
            started.countDown();
            new CountDownLatch(1).await(); // never finishes until interrupted
            return enriching.process(event, attempt);
        });
        PipelineLifecycle lifecycle = new PipelineLifecycle(pipeline, workers, timer, Duration.ofMillis(200));
        lifecycle.start();
        pipeline.submit(event("cust-1", "evt-stuck"));
        assertTrue(started.await(5, TimeUnit.SECONDS));

        lifecycle.stop();

        assertTrue(workers.isShutdown());
        assertTrue(workers.awaitTermination(5, TimeUnit.SECONDS), "the stuck worker was interrupted");
    }

    @Test
    @DisplayName("R18: the lifecycle uses the highest phase, so it stops first")
    void highestPhase() {
        PipelineLifecycle lifecycle = new PipelineLifecycle(pipeline(enriching), workers, timer, Duration.ofSeconds(1));
        assertEquals(SmartLifecycle.DEFAULT_PHASE, lifecycle.getPhase());
    }
}
