package com.engagement.pipeline;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.engagement.pipeline.SubmitResult.Status;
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
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.time.ZoneOffset;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

@Timeout(20)
class EventPipelineTest {

    private static final Duration WAIT = Duration.ofSeconds(10);
    private static final TenantConfig CONFIG = new TenantConfig("PRO", "eu-west");
    private static final Instant NOW = Instant.parse("2026-12-14T10:15:31Z");

    private final InMemoryEventStore store = new InMemoryEventStore();
    private final EventProcessor enriching = new EnrichingEventProcessor(
            new InMemoryTenantDirectory(Map.of("acme", CONFIG, "globex", CONFIG)), store);
    private final DeadLetterQueue deadLetters = new DeadLetterQueue();
    private final PipelineStats stats = new PipelineStats(Clock.systemUTC(), Duration.ofSeconds(60));
    private final List<ExecutorService> pools = new ArrayList<>();

    @AfterEach
    void stopPools() {
        pools.forEach(ExecutorService::shutdownNow);
    }

    private EventPipeline pipeline(int workers, EventProcessor processor, int maxPending) {
        ExecutorService pool = Executors.newFixedThreadPool(workers);
        pools.add(pool);
        // One attempt and no retries: these are the stage 2 tests. Retries are tested in RetryAndDlqTest.
        return new EventPipeline(pool, ManualRetryTimer.immediate(), processor,
                new RetryPolicy(1, Duration.ZERO, 0, new Random(1)), deadLetters, stats,
                Clock.fixed(NOW, ZoneOffset.UTC), maxPending);
    }

    private static EngagementEvent event(String tenantId, String customerId, String eventId) {
        return new EngagementEvent(eventId, tenantId, customerId, Channel.CHAT, "payload " + eventId, Instant.EPOCH);
    }

    private static EngagementEvent event(String customerId, String eventId) {
        return event("acme", customerId, eventId);
    }

    private List<String> storedIds(String tenantId, String customerId) {
        return store.findByCustomer(tenantId, customerId).stream().map(r -> r.event().eventId()).toList();
    }

    private static void awaitIdle(EventPipeline pipeline) throws InterruptedException {
        assertTrue(Waits.until(() -> pipeline.pendingCount() == 0, WAIT), "work did not finish");
    }

    /** Holds every event in the processor until released, and says when the first one has started. */
    private static final class Gate {
        final CountDownLatch started = new CountDownLatch(1);
        final CountDownLatch release = new CountDownLatch(1);

        EventProcessor around(EventProcessor delegate) {
            return (event, attempt) -> {
                started.countDown();
                if (!release.await(10, TimeUnit.SECONDS)) {
                    throw new IllegalStateException("gate was never released");
                }
                return delegate.process(event, attempt);
            };
        }
    }

    /** Each event waits until {@code parties} events are running at once. */
    private static EventProcessor meetAll(int parties, List<Boolean> met, EventProcessor delegate) {
        CountDownLatch together = new CountDownLatch(parties);
        return (event, attempt) -> {
            together.countDown();
            met.add(together.await(5, TimeUnit.SECONDS));
            return delegate.process(event, attempt);
        };
    }

    @Test
    @DisplayName("R1: submit returns ACCEPTED at once, even while the customer's previous event is still running")
    void submitDoesNotWaitForProcessing() throws Exception {
        Gate gate = new Gate();
        EventPipeline pipeline = pipeline(2, gate.around(enriching), 100);

        assertEquals(Status.ACCEPTED, pipeline.submit(event("cust-42", "evt-1")).status());
        assertTrue(gate.started.await(5, TimeUnit.SECONDS), "evt-1 did not start");

        // evt-1 is being processed now. If the lane's lock were held during processing, this call would block.
        assertEquals(Status.ACCEPTED, pipeline.submit(event("cust-42", "evt-2")).status());
        assertEquals(List.of(), storedIds("acme", "cust-42"), "nothing is stored yet");

        gate.release.countDown();
        awaitIdle(pipeline);
        assertEquals(List.of("evt-1", "evt-2"), storedIds("acme", "cust-42"));
    }

    @Test
    @DisplayName("R2: sequence numbers rise in the order events are accepted")
    void sequenceNumbersRise() throws Exception {
        EventPipeline pipeline = pipeline(2, enriching, 100);

        long previous = 0;
        for (int i = 0; i < 20; i++) {
            String customer = i % 2 == 0 ? "cust-1" : "cust-2";
            long sequence = pipeline.submit(event(customer, "evt-" + i)).sequence();
            assertTrue(sequence > previous, "sequence " + sequence + " after " + previous);
            previous = sequence;
        }
        awaitIdle(pipeline);
    }

    @Test
    @DisplayName("R5: two customers' events are processed at the same time")
    void customersRunInParallel() throws Exception {
        List<Boolean> met = new CopyOnWriteArrayList<>();
        EventPipeline pipeline = pipeline(2, meetAll(2, met, enriching), 100);

        pipeline.submit(event("cust-A", "evt-A1"));
        pipeline.submit(event("cust-B", "evt-B1"));

        awaitIdle(pipeline);
        assertEquals(List.of(true, true), met, "both events must have been running together");
    }

    @Test
    @DisplayName("R6: with one worker, a customer's single event doesn't wait behind another customer's long queue")
    void customersTakeTurns() throws Exception {
        Gate gate = new Gate();
        List<String> finished = Collections.synchronizedList(new ArrayList<>());
        EventProcessor recording = (event, attempt) -> {
            ProcessingResult result = enriching.process(event, attempt);
            finished.add(event.event().eventId());
            return result;
        };
        // Only A's first event is held, so B can be submitted while A's lane is busy.
        EventProcessor holdFirst = (event, attempt) -> event.event().eventId().equals("evt-A0")
                ? gate.around(recording).process(event, attempt)
                : recording.process(event, attempt);
        EventPipeline pipeline = pipeline(1, holdFirst, 1_000);

        for (int i = 0; i < 100; i++) {
            pipeline.submit(event("cust-A", "evt-A" + i));
        }
        assertTrue(gate.started.await(5, TimeUnit.SECONDS));
        pipeline.submit(event("cust-B", "evt-B0"));
        gate.release.countDown();

        awaitIdle(pipeline);
        // A's lane went to the back of the line after A0, behind B's lane.
        assertEquals(List.of("evt-A0", "evt-B0", "evt-A1"), finished.subList(0, 3));
        assertEquals(101, finished.size());
    }

    @Test
    @DisplayName("R7: the same customerId in two tenants has two lanes, which run at the same time")
    void tenantsHaveSeparateLanes() throws Exception {
        List<Boolean> met = new CopyOnWriteArrayList<>();
        EventPipeline pipeline = pipeline(2, meetAll(2, met, enriching), 100);

        pipeline.submit(event("acme", "cust-1", "evt-1"));
        pipeline.submit(event("globex", "cust-1", "evt-1"));

        awaitIdle(pipeline);
        assertEquals(List.of(true, true), met);
        assertEquals(List.of("evt-1"), storedIds("acme", "cust-1"));
        assertEquals(List.of("evt-1"), storedIds("globex", "cust-1"));
    }

    @Test
    @DisplayName("R9: a lane is removed once its events finish, and the customer's next event starts a new one")
    void emptyLanesAreRemoved() throws Exception {
        EventPipeline pipeline = pipeline(2, enriching, 100);

        pipeline.submit(event("cust-42", "evt-1"));
        pipeline.submit(event("cust-42", "evt-2"));
        awaitIdle(pipeline);
        assertEquals(0, pipeline.openLaneCount());

        pipeline.submit(event("cust-42", "evt-3"));
        awaitIdle(pipeline);
        assertEquals(0, pipeline.openLaneCount());
        assertEquals(List.of("evt-1", "evt-2", "evt-3"), storedIds("acme", "cust-42"));
    }

    @Test
    @DisplayName("R10: a processed event is stored with its tenant config and 1 attempt")
    void storesEnrichedRecord() throws Exception {
        EventPipeline pipeline = pipeline(2, enriching, 100);

        long sequence = pipeline.submit(event("cust-42", "evt-1")).sequence();
        awaitIdle(pipeline);

        StoredRecord record = store.findByCustomer("acme", "cust-42").get(0);
        assertEquals(CONFIG, record.tenantConfig());
        assertEquals(1, record.attempts());
        assertEquals(sequence, record.sequence());
    }

    @Test
    @DisplayName("R11: a second copy of a stored event finishes as DUPLICATE and leaves one record")
    void secondCopyIsDuplicate() throws Exception {
        List<Outcome> outcomes = new CopyOnWriteArrayList<>();
        EventPipeline pipeline = pipeline(2, (event, attempt) -> {
            ProcessingResult result = enriching.process(event, attempt);
            outcomes.add(result.outcome());
            return result;
        }, 100);

        pipeline.submit(event("cust-42", "evt-1"));
        pipeline.submit(event("cust-42", "evt-1"));
        awaitIdle(pipeline);

        assertEquals(List.of(Outcome.SAVED, Outcome.DUPLICATE), outcomes);
        assertEquals(List.of("evt-1"), storedIds("acme", "cust-42"));
        assertEquals(List.of(), deadLetters.list());
    }

    @Test
    @DisplayName("R12: an unknown tenant goes to the DLQ as PERMANENT, and the lane continues")
    void unknownTenantIsReported() throws Exception {
        EventPipeline pipeline = pipeline(2, enriching, 100);

        pipeline.submit(event("nobody", "cust-42", "evt-1"));
        pipeline.submit(event("nobody", "cust-42", "evt-2"));
        awaitIdle(pipeline);

        List<DeadLetter> entries = deadLetters.list();
        assertEquals(List.of("evt-1", "evt-2"), entries.stream().map(d -> d.event().event().eventId()).toList());
        assertTrue(entries.stream().allMatch(d -> d.failureType() == FailureType.PERMANENT));
        assertTrue(entries.get(0).reason().contains("nobody"));
        assertEquals(0, pipeline.openLaneCount());
    }

    @Test
    @DisplayName("R13: a processor that throws is a TEMPORARY failure, and the next event in the lane still runs")
    void exceptionDoesNotStallTheLane() throws Exception {
        EventPipeline pipeline = pipeline(2, (event, attempt) -> {
            if (event.event().eventId().equals("evt-boom")) {
                throw new IllegalStateException("simulated bug");
            }
            return enriching.process(event, attempt);
        }, 100);

        pipeline.submit(event("cust-42", "evt-boom"));
        pipeline.submit(event("cust-42", "evt-2"));
        awaitIdle(pipeline);

        List<DeadLetter> entries = deadLetters.list();
        assertEquals(1, entries.size());
        assertEquals(FailureType.TEMPORARY, entries.get(0).failureType());
        assertTrue(entries.get(0).reason().contains("simulated bug"));
        assertEquals(List.of("evt-2"), storedIds("acme", "cust-42"));
    }

    @Test
    @DisplayName("R14: at the pending limit submit returns FULL and queues nothing; after work finishes it accepts again")
    void pendingLimit() throws Exception {
        Gate gate = new Gate();
        EventPipeline pipeline = pipeline(1, gate.around(enriching), 2);

        assertEquals(Status.ACCEPTED, pipeline.submit(event("cust-1", "evt-1")).status());
        assertEquals(Status.ACCEPTED, pipeline.submit(event("cust-2", "evt-2")).status());
        assertTrue(gate.started.await(5, TimeUnit.SECONDS));

        SubmitResult rejected = pipeline.submit(event("cust-3", "evt-3"));
        assertEquals(Status.FULL, rejected.status());
        assertEquals(2, pipeline.pendingCount());
        assertEquals(2, pipeline.openLaneCount(), "no lane was created for the rejected event");

        gate.release.countDown();
        awaitIdle(pipeline);
        assertEquals(List.of(), storedIds("acme", "cust-3"));

        assertEquals(Status.ACCEPTED, pipeline.submit(event("cust-3", "evt-3")).status());
        awaitIdle(pipeline);
        assertEquals(List.of("evt-3"), storedIds("acme", "cust-3"));
    }

    @Test
    @DisplayName("R14: senders racing for the last slots never go over the limit")
    void limitHoldsUnderRace() throws Exception {
        Gate gate = new Gate();
        EventPipeline pipeline = pipeline(1, gate.around(enriching), 10);
        ExecutorService senders = Executors.newFixedThreadPool(16);
        pools.add(senders);
        CountDownLatch go = new CountDownLatch(1);
        List<Status> statuses = new CopyOnWriteArrayList<>();

        CountDownLatch done = new CountDownLatch(50);
        for (int i = 0; i < 50; i++) {
            String id = "evt-" + i;
            senders.execute(() -> {
                try {
                    go.await();
                    statuses.add(pipeline.submit(event("cust-" + id, id)).status());
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                } finally {
                    done.countDown();
                }
            });
        }
        go.countDown();
        assertTrue(done.await(10, TimeUnit.SECONDS));

        assertEquals(10, statuses.stream().filter(s -> s == Status.ACCEPTED).count());
        assertEquals(40, statuses.stream().filter(s -> s == Status.FULL).count());
        gate.release.countDown();
        awaitIdle(pipeline);
    }
}
