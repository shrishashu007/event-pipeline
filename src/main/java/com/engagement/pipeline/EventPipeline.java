package com.engagement.pipeline;

import com.engagement.pipeline.dlq.DeadLetter;
import com.engagement.pipeline.dlq.DeadLetterQueue;
import com.engagement.pipeline.dlq.FailureType;
import com.engagement.pipeline.lane.Lane;
import com.engagement.pipeline.lane.LaneKey;
import com.engagement.pipeline.model.AcceptedEvent;
import com.engagement.pipeline.model.EngagementEvent;
import com.engagement.pipeline.processing.EventProcessor;
import com.engagement.pipeline.processing.Outcome;
import com.engagement.pipeline.processing.ProcessingResult;
import com.engagement.pipeline.retry.RetryPolicy;
import com.engagement.pipeline.retry.RetryTimer;
import com.engagement.pipeline.stats.PipelineStats;
import com.engagement.pipeline.stats.StatsSnapshot;
import java.lang.System.Logger.Level;
import java.time.Clock;
import java.time.Duration;
import java.util.Comparator;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.Executor;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.Function;

/**
 * Accepts events into per-customer lanes and runs them on a shared pool of workers.
 *
 * <p>A lane is with the pool at most once at a time, so one customer's events run one after another, in the order
 * they were accepted. Each turn runs one attempt at one event, then the lane goes to the back of the pool's line,
 * so customers take turns. No lock is held while an event is processed.
 *
 * <p>A temporary failure leaves the event at the front of its lane, and a timer hands the lane back to the pool
 * after a wait, so no worker sleeps. An event that can't succeed goes to the DLQ and its lane carries on.
 *
 * <p>The pipeline doesn't own its thread pools. After {@link #shutdown(Duration)}, whoever created them stops them.
 */
public final class EventPipeline {

    private static final System.Logger LOG = System.getLogger(EventPipeline.class.getName());

    private final Executor workers;
    private final RetryTimer retryTimer;
    private final EventProcessor processor;
    private final RetryPolicy retryPolicy;
    private final DeadLetterQueue deadLetters;
    private final PipelineStats stats;
    private final Clock clock;
    private final int maxPending;

    private final ConcurrentMap<LaneKey, Lane> lanes = new ConcurrentHashMap<>();
    private final AtomicLong nextSequence = new AtomicLong(1);

    // Pending = accepted and not yet finished, including events waiting to retry. Shutdown waits on `idle`, which
    // is signalled whenever pending drops to zero.
    private final AtomicInteger pending = new AtomicInteger();
    private final ReentrantLock idleLock = new ReentrantLock();
    private final Condition idle = idleLock.newCondition();
    private volatile boolean shuttingDown;

    public EventPipeline(
            Executor workers,
            RetryTimer retryTimer,
            EventProcessor processor,
            RetryPolicy retryPolicy,
            DeadLetterQueue deadLetters,
            PipelineStats stats,
            Clock clock,
            int maxPending) {
        this.workers = Objects.requireNonNull(workers, "workers");
        this.retryTimer = Objects.requireNonNull(retryTimer, "retryTimer");
        this.processor = Objects.requireNonNull(processor, "processor");
        this.retryPolicy = Objects.requireNonNull(retryPolicy, "retryPolicy");
        this.deadLetters = Objects.requireNonNull(deadLetters, "deadLetters");
        this.stats = Objects.requireNonNull(stats, "stats");
        this.clock = Objects.requireNonNull(clock, "clock");
        if (maxPending < 1) {
            throw new IllegalArgumentException("maxPending must be at least 1, was " + maxPending);
        }
        this.maxPending = maxPending;
    }

    /** Queues the event in its customer's lane and returns without waiting for it to be processed. */
    public SubmitResult submit(EngagementEvent event) {
        Objects.requireNonNull(event, "event");
        if (shuttingDown) {
            return SubmitResult.shuttingDown();
        }
        if (!reserveSlot()) {
            return SubmitResult.full();
        }
        // Checked again now that the slot is held. Shutdown sets its flag and then waits for pending to reach
        // zero, so once it has seen zero, every sender after that sees the flag here and backs out.
        if (shuttingDown) {
            release();
            return SubmitResult.shuttingDown();
        }
        // Counted before it joins the lane, so a worker can't start it before it is counted as queued.
        stats.onAccepted();
        long sequence = enqueue(LaneKey.of(event), lane -> lane.add(event, nextSequence::getAndIncrement));
        return SubmitResult.accepted(sequence);
    }

    /**
     * Takes an entry out of the DLQ and adds its event to the back of its lane, with its original sequence number
     * and fresh attempts.
     */
    public ReplayResult replay(String deadLetterId) {
        if (shuttingDown) {
            return ReplayResult.SHUTTING_DOWN;
        }
        // Reserve room before taking the entry, so that a FULL answer never removes it from the DLQ.
        if (!reserveSlot()) {
            return ReplayResult.FULL;
        }
        if (shuttingDown) {
            release();
            return ReplayResult.SHUTTING_DOWN;
        }
        Optional<DeadLetter> taken = deadLetters.take(deadLetterId);
        if (taken.isEmpty()) {
            release();
            return ReplayResult.NOT_FOUND;
        }
        AcceptedEvent event = taken.get().event();
        stats.onReplayed();
        enqueue(LaneKey.of(event.event()), lane -> lane.addAccepted(event));
        return ReplayResult.REPLAYED;
    }

    /**
     * Stops accepting events and replays, then waits for pending events to finish, retries included.
     *
     * <p>Workers and the timer keep running meanwhile. Returns as soon as nothing is pending, or at the time
     * limit. Anything unfinished, and every DLQ entry, is logged, because it is lost when the process stops.
     */
    public ShutdownReport shutdown(Duration timeout) throws InterruptedException {
        shuttingDown = true;
        boolean completed = awaitIdle(timeout);

        List<AcceptedEvent> unfinished = lanes.values().stream()
                .flatMap(lane -> lane.unfinished().stream())
                .sorted(Comparator.comparingLong(AcceptedEvent::sequence))
                .toList();
        List<DeadLetter> lost = deadLetters.list();
        for (AcceptedEvent event : unfinished) {
            LOG.log(Level.WARNING, "Unfinished at shutdown: tenantId={0} eventId={1}",
                    event.event().tenantId(), event.event().eventId());
        }
        for (DeadLetter entry : lost) {
            LOG.log(Level.WARNING, "DLQ entry lost at shutdown: {0} tenantId={1} eventId={2}",
                    entry.id(), entry.event().event().tenantId(), entry.event().event().eventId());
        }
        return new ShutdownReport(completed, unfinished, lost);
    }

    /** The live numbers. Exact once nothing is moving; may disagree briefly while events are in progress. */
    public StatsSnapshot stats() {
        return stats.snapshot(deadLetters.size());
    }

    /** Events accepted but not yet finished, including those waiting to retry. */
    public int pendingCount() {
        return pending.get();
    }

    /** Lanes that still have unfinished events. */
    public int openLaneCount() {
        return lanes.size();
    }

    private boolean awaitIdle(Duration timeout) throws InterruptedException {
        long remaining = timeout.toNanos();
        idleLock.lock();
        try {
            // Checking and waiting happen under idleLock, and release() signals under it too, so a drop to zero
            // can't slip in between the check and the wait.
            while (pending.get() > 0) {
                if (remaining <= 0) {
                    return false;
                }
                remaining = idle.awaitNanos(remaining);
            }
            return true;
        } finally {
            idleLock.unlock();
        }
    }

    /** Reserves a pending slot, or returns false at the limit. Two senders can't both take the last slot. */
    private boolean reserveSlot() {
        if (pending.incrementAndGet() > maxPending) {
            release();
            return false;
        }
        return true;
    }

    private void release() {
        if (pending.decrementAndGet() == 0) {
            idleLock.lock();
            try {
                idle.signalAll();
            } finally {
                idleLock.unlock();
            }
        }
    }

    /** Adds to the customer's lane, starting a new lane if the current one has closed. */
    private long enqueue(LaneKey key, Function<Lane, Lane.AddResult> add) {
        while (true) {
            Lane lane = lanes.computeIfAbsent(key, Lane::new);
            Lane.AddResult added = add.apply(lane);
            switch (added.status()) {
                case FIRST:
                    handToPool(lane);
                    return added.accepted().sequence();
                case QUEUED:
                    return added.accepted().sequence();
                case CLOSED:
                    // The lane emptied and closed after we found it. Remove it, unless a newer lane has already
                    // replaced it, and try again with a new one.
                    lanes.remove(key, lane);
                    break;
                default:
                    throw new IllegalStateException("unknown status " + added.status());
            }
        }
    }

    private void handToPool(Lane lane) {
        workers.execute(() -> runFront(lane));
    }

    /** One turn of a lane: one attempt at its front event. Runs on a worker thread. */
    private void runFront(Lane lane) {
        // Read under the lane's lock, then process with no lock held, so new events can join the lane meanwhile.
        Lane.Attempt attempt = lane.startAttempt();
        if (attempt.number() == 1) {
            stats.onFirstAttemptStarted();
        }
        ProcessingResult result = process(attempt);

        if (result.outcome() == Outcome.TEMPORARY_FAILURE && scheduleRetry(lane, attempt)) {
            // The event stays at the front and the lane stays open, so the customer's next event can't overtake
            // it. This worker is now free for other lanes.
            return;
        }
        if (result.outcome().isFailure()) {
            deadLetter(attempt, result);
        }
        // Before finish(), so that once nothing is pending, the stats are already settled.
        stats.onFinished(result.outcome(), attempt.event().event().channel());
        finish(lane);
    }

    /** An exception, or a missing result, counts as a temporary failure, so the lane always moves on. */
    private ProcessingResult process(Lane.Attempt attempt) {
        try {
            return Objects.requireNonNull(
                    processor.process(attempt.event(), attempt.number()), "processor returned no result");
        } catch (Exception e) {
            return ProcessingResult.temporaryFailure("Unexpected error: " + e);
        }
    }

    /** Returns true if a retry was scheduled, false if the event has no attempts left. */
    private boolean scheduleRetry(Lane lane, Lane.Attempt attempt) {
        Optional<Duration> wait = retryPolicy.waitAfterFailedAttempt(attempt.number());
        if (wait.isEmpty()) {
            return false;
        }
        try {
            retryTimer.schedule(wait.get(), () -> handToPool(lane));
            stats.onRetryScheduled();
            return true;
        } catch (RuntimeException e) {
            // Without a timer the lane would be stuck, so give up on the event instead.
            LOG.log(Level.WARNING, "Could not schedule a retry, sending the event to the DLQ", e);
            return false;
        }
    }

    private void deadLetter(Lane.Attempt attempt, ProcessingResult failure) {
        FailureType type = failure.outcome() == Outcome.PERMANENT_FAILURE ? FailureType.PERMANENT : FailureType.TEMPORARY;
        deadLetters.add(attempt.event(), failure.reason(), type, attempt.number(), clock.instant());
    }

    private void finish(Lane lane) {
        if (lane.finishFront()) {
            handToPool(lane);
        } else {
            // remove(key, lane) never removes a newer lane that a sender has already put in its place.
            lanes.remove(lane.key(), lane);
        }
        // Last, so that once nothing is pending, every lane has already been removed.
        release();
    }
}
