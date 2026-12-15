package com.engagement.app.config;

import com.engagement.pipeline.EventPipeline;
import com.engagement.pipeline.demo.LoadGenerator;
import com.engagement.pipeline.dlq.DeadLetterQueue;
import com.engagement.pipeline.model.TenantConfig;
import com.engagement.pipeline.processing.EnrichingEventProcessor;
import com.engagement.pipeline.processing.FailureSimulator;
import com.engagement.pipeline.processing.InMemoryTenantDirectory;
import com.engagement.pipeline.processing.TenantDirectory;
import com.engagement.pipeline.retry.RetryPolicy;
import com.engagement.pipeline.retry.ScheduledRetryTimer;
import com.engagement.pipeline.stats.PipelineStats;
import com.engagement.pipeline.store.InMemoryEventStore;
import java.time.Clock;
import java.util.Map;
import java.util.Random;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Collectors;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

/**
 * Creates the pipeline core from configuration. This is the only place the core's objects are put together.
 */
@Configuration(proxyBeanMethods = false)
@EnableConfigurationProperties(PipelineProperties.class)
public class PipelineConfiguration {

    @Bean
    Clock clock() {
        return Clock.systemUTC();
    }

    // destroyMethod = "": PipelineLifecycle stops both pools after the pipeline has drained. Left to Spring, it
    // would call close() on them, which waits for running tasks with no time limit.
    @Bean(destroyMethod = "")
    ExecutorService pipelineWorkers(PipelineProperties properties) {
        return Executors.newFixedThreadPool(properties.workers(), named("pipeline-worker-"));
    }

    @Bean(destroyMethod = "")
    ScheduledExecutorService pipelineRetryTimer() {
        return Executors.newSingleThreadScheduledExecutor(named("pipeline-retry-timer-"));
    }

    @Bean
    InMemoryEventStore eventStore() {
        return new InMemoryEventStore();
    }

    @Bean
    TenantDirectory tenantDirectory(PipelineProperties properties) {
        Map<String, TenantConfig> tenants = properties.tenants().entrySet().stream().collect(Collectors.toMap(
                Map.Entry::getKey, e -> new TenantConfig(e.getValue().plan(), e.getValue().region())));
        return new InMemoryTenantDirectory(tenants);
    }

    @Bean
    FailureSimulator failureSimulator(
            PipelineProperties properties, TenantDirectory tenantDirectory, InMemoryEventStore eventStore) {
        return new FailureSimulator(new EnrichingEventProcessor(tenantDirectory, eventStore),
                properties.simulatedFailureRate(), new Random());
    }

    @Bean
    DeadLetterQueue deadLetterQueue() {
        return new DeadLetterQueue();
    }

    @Bean
    PipelineStats pipelineStats(Clock clock, PipelineProperties properties) {
        return new PipelineStats(clock, properties.throughputWindow());
    }

    @Bean
    EventPipeline eventPipeline(
            @Qualifier("pipelineWorkers") ExecutorService workers,
            @Qualifier("pipelineRetryTimer") ScheduledExecutorService timer,
            FailureSimulator failureSimulator,
            DeadLetterQueue deadLetterQueue,
            PipelineStats pipelineStats,
            Clock clock,
            PipelineProperties properties) {
        PipelineProperties.Retry retry = properties.retry();
        return new EventPipeline(workers, new ScheduledRetryTimer(timer), failureSimulator,
                new RetryPolicy(retry.maxAttempts(), retry.firstWait(), retry.maxExtra(), new Random()),
                deadLetterQueue, pipelineStats, clock, properties.maxPending());
    }

    @Bean
    LoadGenerator loadGenerator(EventPipeline eventPipeline, PipelineProperties properties, Clock clock) {
        return new LoadGenerator(eventPipeline::submit, properties.demo().loadTenant(), new Random(), clock);
    }

    @Bean
    PipelineLifecycle pipelineLifecycle(
            EventPipeline eventPipeline,
            @Qualifier("pipelineWorkers") ExecutorService workers,
            @Qualifier("pipelineRetryTimer") ScheduledExecutorService timer,
            PipelineProperties properties) {
        return new PipelineLifecycle(eventPipeline, workers, timer, properties.shutdownTimeout());
    }

    private static ThreadFactory named(String prefix) {
        AtomicInteger number = new AtomicInteger();
        return runnable -> {
            Thread thread = new Thread(runnable, prefix + number.incrementAndGet());
            thread.setDaemon(false);
            return thread;
        };
    }
}
