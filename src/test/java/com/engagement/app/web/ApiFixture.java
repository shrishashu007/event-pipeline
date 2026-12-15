package com.engagement.app.web;

import static org.junit.jupiter.api.Assertions.assertTrue;

import com.engagement.pipeline.EventPipeline;
import com.engagement.pipeline.demo.LoadGenerator;
import com.engagement.pipeline.dlq.DeadLetterQueue;
import com.engagement.pipeline.model.TenantConfig;
import com.engagement.pipeline.processing.EnrichingEventProcessor;
import com.engagement.pipeline.processing.EventProcessor;
import com.engagement.pipeline.processing.FailureSimulator;
import com.engagement.pipeline.processing.InMemoryTenantDirectory;
import com.engagement.pipeline.retry.ManualRetryTimer;
import com.engagement.pipeline.retry.RetryPolicy;
import com.engagement.pipeline.stats.PipelineStats;
import com.engagement.pipeline.store.InMemoryEventStore;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.Map;
import java.util.Random;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.function.UnaryOperator;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;

/**
 * A fresh pipeline behind the real controllers, served through Spring MVC by MockMvc without starting a server.
 * Each test gets its own, so tests never see each other's events.
 */
final class ApiFixture implements AutoCloseable {

    static final Instant NOW = Instant.parse("2026-12-14T10:15:31Z");

    final InMemoryEventStore store = new InMemoryEventStore();
    final DeadLetterQueue deadLetters = new DeadLetterQueue();
    final FailureSimulator simulator;
    final EventPipeline pipeline;
    final MockMvc mvc;
    private final ExecutorService workers = Executors.newFixedThreadPool(2);

    ApiFixture() {
        this(10_000, UnaryOperator.identity());
    }

    /** @param wrap lets a test wrap the processor, for example to hold an event */
    ApiFixture(int maxPending, UnaryOperator<EventProcessor> wrap) {
        Clock clock = Clock.fixed(NOW, ZoneOffset.UTC);
        InMemoryTenantDirectory tenants = new InMemoryTenantDirectory(Map.of(
                "acme", new TenantConfig("PRO", "eu-west"), "globex", new TenantConfig("FREE", "us-east")));
        simulator = new FailureSimulator(new EnrichingEventProcessor(tenants, store), 0.0, new Random(1));
        pipeline = new EventPipeline(workers, ManualRetryTimer.immediate(), wrap.apply(simulator),
                RetryPolicy.defaults(new Random(7)), deadLetters,
                new PipelineStats(Clock.systemUTC(), Duration.ofSeconds(60)), clock, maxPending);
        LoadGenerator load = new LoadGenerator(pipeline::submit, "acme", new Random(3), clock);
        mvc = MockMvcBuilders
                .standaloneSetup(
                        new EventController(pipeline),
                        new DlqController(pipeline, deadLetters),
                        new StatsController(pipeline),
                        new RecordsController(store),
                        new DemoController(simulator, load))
                .setControllerAdvice(new ApiExceptionHandler())
                .build();
    }

    void awaitIdle() throws InterruptedException {
        long deadline = System.nanoTime() + Duration.ofSeconds(10).toNanos();
        while (pipeline.pendingCount() > 0) {
            assertTrue(System.nanoTime() < deadline, "work did not finish");
            Thread.sleep(2);
        }
    }

    static String event(String tenantId, String customerId, String eventId) {
        return """
                {"eventId": "%s", "tenantId": "%s", "customerId": "%s", "channel": "CHAT",
                 "payload": "Where is my order?", "timestamp": "2026-12-14T10:15:30Z"}
                """.formatted(eventId, tenantId, customerId);
    }

    @Override
    public void close() {
        workers.shutdownNow();
    }
}
