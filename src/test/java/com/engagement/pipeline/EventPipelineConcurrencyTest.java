package com.engagement.pipeline;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.engagement.pipeline.dlq.DeadLetterQueue;
import com.engagement.pipeline.lane.LaneKey;
import com.engagement.pipeline.model.AcceptedEvent;
import com.engagement.pipeline.model.Channel;
import com.engagement.pipeline.model.EngagementEvent;
import com.engagement.pipeline.model.TenantConfig;
import com.engagement.pipeline.processing.EnrichingEventProcessor;
import com.engagement.pipeline.processing.EventProcessor;
import com.engagement.pipeline.processing.InMemoryTenantDirectory;
import com.engagement.pipeline.processing.Outcome;
import com.engagement.pipeline.processing.ProcessingResult;
import com.engagement.pipeline.retry.ManualRetryTimer;
import com.engagement.pipeline.retry.RetryPolicy;
import com.engagement.pipeline.stats.PipelineStats;
import com.engagement.pipeline.store.InMemoryEventStore;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicIntegerArray;
import java.util.concurrent.locks.LockSupport;
import java.util.stream.IntStream;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

class EventPipelineConcurrencyTest {

    private static final TenantConfig CONFIG = new TenantConfig("PRO", "eu-west");

    private final List<ExecutorService> pools = new ArrayList<>();
    private final DeadLetterQueue deadLetters = new DeadLetterQueue();
    private final PipelineStats stats = new PipelineStats(Clock.systemUTC(), Duration.ofSeconds(60));

    @AfterEach
    void stopPools() {
        pools.forEach(ExecutorService::shutdownNow);
    }

    private ExecutorService pool(int threads) {
        ExecutorService pool = Executors.newFixedThreadPool(threads);
        pools.add(pool);
        return pool;
    }

    private EventPipeline pipeline(int workers, EventProcessor processor) {
        // One attempt and no retries: these are the stage 2 ordering tests.
        return new EventPipeline(pool(workers), ManualRetryTimer.immediate(), processor,
                new RetryPolicy(1, Duration.ZERO, 0, new Random(1)), deadLetters, stats, Clock.systemUTC(),
                Integer.MAX_VALUE);
    }

    private static EngagementEvent event(String customerId, String eventId) {
        return new EngagementEvent(eventId, "acme", customerId, Channel.CHAT, eventId, Instant.EPOCH);
    }

    /** Runs each producer on its own thread, all released together, and waits for them to finish. */
    private void runProducers(int count, IntConsumerWithIndex producer) throws InterruptedException {
        ExecutorService producers = pool(count);
        CountDownLatch go = new CountDownLatch(1);
        CountDownLatch done = new CountDownLatch(count);
        for (int p = 0; p < count; p++) {
            int index = p;
            producers.execute(() -> {
                try {
                    go.await();
                    producer.run(index);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                } finally {
                    done.countDown();
                }
            });
        }
        go.countDown();
        assertTrue(done.await(60, TimeUnit.SECONDS), "producers did not finish");
    }

    @FunctionalInterface
    private interface IntConsumerWithIndex {
        void run(int index) throws InterruptedException;
    }

    /**
     * Wraps a processor and records the most events of one customer that were ever running at the same moment.
     * An optional short pause inside widens the window in which a second worker could wrongly join.
     */
    private static final class OverlapDetector implements EventProcessor {
        private final Map<LaneKey, AtomicInteger> running = new ConcurrentHashMap<>();
        private final AtomicInteger worst = new AtomicInteger();
        private final EventProcessor delegate;
        private final long maxPauseNanos;

        OverlapDetector(EventProcessor delegate, long maxPauseNanos) {
            this.delegate = delegate;
            this.maxPauseNanos = maxPauseNanos;
        }

        @Override
        public ProcessingResult process(AcceptedEvent event, int attempt)
                throws Exception {
            AtomicInteger counter = running.computeIfAbsent(LaneKey.of(event.event()), k -> new AtomicInteger());
            worst.accumulateAndGet(counter.incrementAndGet(), Math::max);
            try {
                if (maxPauseNanos > 0) {
                    LockSupport.parkNanos(ThreadLocalRandom.current().nextLong(maxPauseNanos)); // simulated work
                }
                return delegate.process(event, attempt);
            } finally {
                counter.decrementAndGet();
            }
        }
    }

    @Test
    @Timeout(120)
    @DisplayName("R3: with many customers and 8 workers, every customer's records come back in submission order")
    void eachCustomerKeepsItsOrder() throws Exception {
        int producers = 4;
        int customersPerProducer = 10;
        int eventsPerCustomer = 50;
        InMemoryEventStore store = new InMemoryEventStore();
        EventProcessor enriching =
                new EnrichingEventProcessor(new InMemoryTenantDirectory(Map.of("acme", CONFIG)), store);
        EventPipeline pipeline = pipeline(8, new OverlapDetector(enriching, 50_000));

        // Each producer owns its customers, so the order it submits in is the order they're accepted in.
        runProducers(producers, p -> {
            for (int i = 0; i < eventsPerCustomer; i++) {
                for (int c = 0; c < customersPerProducer; c++) {
                    String customer = "cust-" + p + "-" + c;
                    pipeline.submit(event(customer, customer + "/" + i));
                }
            }
        });
        assertTrue(Waits.until(() -> pipeline.pendingCount() == 0, Duration.ofSeconds(60)), "work did not finish");

        for (int p = 0; p < producers; p++) {
            for (int c = 0; c < customersPerProducer; c++) {
                String customer = "cust-" + p + "-" + c;
                List<String> expected =
                        IntStream.range(0, eventsPerCustomer).mapToObj(i -> customer + "/" + i).toList();
                List<String> actual = store.findByCustomer("acme", customer).stream()
                        .map(r -> r.event().eventId())
                        .toList();
                assertEquals(expected, actual, customer);
            }
        }
        assertEquals(List.of(), deadLetters.list());
    }

    @Test
    @Timeout(120)
    @DisplayName("R4: however many workers are free, no two events of one customer are processed at once")
    void oneEventPerCustomerAtATime() throws Exception {
        AtomicInteger processed = new AtomicInteger();
        OverlapDetector detector = new OverlapDetector((event, attempt) -> {
            processed.incrementAndGet();
            return ProcessingResult.of(Outcome.SAVED);
        }, 50_000);
        EventPipeline pipeline = pipeline(16, detector);
        int producers = 8;
        int eventsPerProducer = 2_000;

        // Every producer sends to the same few customers, so each lane is fed from many threads at once.
        runProducers(producers, p -> {
            for (int i = 0; i < eventsPerProducer; i++) {
                pipeline.submit(event("cust-" + (i % 4), "evt-" + p + "-" + i));
            }
        });
        boolean finished = Waits.until(() -> pipeline.pendingCount() == 0, Duration.ofSeconds(60));

        assertEquals(1, detector.worst.get(), "most events of one customer running at once");
        assertTrue(finished, "work did not finish");
        assertEquals(producers * eventsPerProducer, processed.get());
    }

    @Test
    @Timeout(120)
    @DisplayName("R8: an event added just as its lane finishes its only event is processed, exactly once")
    void noEventIsStrandedWhenLanesClose() throws Exception {
        int producers = 8;
        int eventsPerProducer = 20_000;
        // started[p] = highest index of customer p's events that the processor has begun.
        AtomicIntegerArray started = new AtomicIntegerArray(producers);
        AtomicInteger outOfOrder = new AtomicInteger();
        for (int p = 0; p < producers; p++) {
            started.set(p, -1);
        }
        Set<String> seen = ConcurrentHashMap.newKeySet();
        AtomicInteger processed = new AtomicInteger();
        OverlapDetector detector = new OverlapDetector((event, attempt) -> {
            String[] parts = event.event().eventId().split("-"); // evt-<producer>-<index>
            int index = Integer.parseInt(parts[2]);
            if (started.getAndAccumulate(Integer.parseInt(parts[1]), index, Math::max) >= index) {
                outOfOrder.incrementAndGet();
            }
            seen.add(event.event().eventId());
            processed.incrementAndGet();
            return ProcessingResult.of(Outcome.SAVED);
        }, 0);
        EventPipeline pipeline = pipeline(8, detector);

        // Each producer adds its next event only once the worker has its previous one, so the lane holds a
        // single event that is about to finish. The add then races with "remove, check empty, close" (D6) on
        // every round. A small random delay varies exactly where in that step it lands.
        runProducers(producers, p -> {
            ThreadLocalRandom random = ThreadLocalRandom.current();
            for (int i = 0; i < eventsPerProducer; i++) {
                pipeline.submit(event("cust-" + p, "evt-" + p + "-" + i));
                long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
                while (started.get(p) < i) {
                    if (System.nanoTime() > deadline) {
                        return; // the event was stranded; the assertions below report it
                    }
                    Thread.onSpinWait();
                }
                for (int spin = random.nextInt(100); spin > 0; spin--) {
                    Thread.onSpinWait();
                }
            }
        });
        boolean finished = Waits.until(() -> pipeline.pendingCount() == 0, Duration.ofSeconds(30));

        assertEquals(0, outOfOrder.get(), "events run out of order");
        assertEquals(1, detector.worst.get(), "most events of one customer running at once");
        assertTrue(finished, "an event was stranded: " + pipeline.pendingCount() + " still pending");
        assertEquals(producers * eventsPerProducer, processed.get(), "each event processed exactly once");
        assertEquals(producers * eventsPerProducer, seen.size());
        assertEquals(0, pipeline.openLaneCount());
    }
}
