package com.engagement.pipeline;

import com.engagement.pipeline.lane.Lane;
import com.engagement.pipeline.lane.LaneKey;
import com.engagement.pipeline.model.AcceptedEvent;
import com.engagement.pipeline.model.EngagementEvent;
import com.engagement.pipeline.processing.EventProcessor;
import com.engagement.pipeline.processing.ProcessingResult;
import java.lang.System.Logger.Level;
import java.util.Objects;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.Executor;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Accepts events into per-customer lanes and runs them on a shared pool of workers.
 *
 * <p>A lane is with the pool at most once at a time, so one customer's events run one after another, in the order
 * they were accepted. Each turn runs one event, then the lane goes to the back of the pool's line, so customers
 * take turns. No lock is held while an event is processed.
 */
public final class EventPipeline {

    private static final System.Logger LOG = System.getLogger(EventPipeline.class.getName());

    private final Executor workers;
    private final EventProcessor processor;
    private final FailedEventHandler failedEvents;
    private final int maxPending;

    private final ConcurrentMap<LaneKey, Lane> lanes = new ConcurrentHashMap<>();
    private final AtomicLong nextSequence = new AtomicLong(1);
    private final AtomicInteger pending = new AtomicInteger();

    public EventPipeline(Executor workers, EventProcessor processor, FailedEventHandler failedEvents, int maxPending) {
        this.workers = Objects.requireNonNull(workers, "workers");
        this.processor = Objects.requireNonNull(processor, "processor");
        this.failedEvents = Objects.requireNonNull(failedEvents, "failedEvents");
        if (maxPending < 1) {
            throw new IllegalArgumentException("maxPending must be at least 1, was " + maxPending);
        }
        this.maxPending = maxPending;
    }

    /** Queues the event in its customer's lane and returns without waiting for it to be processed. */
    public SubmitResult submit(EngagementEvent event) {
        Objects.requireNonNull(event, "event");

        // Reserve a slot first and give it back if that went over the limit. A separate "check, then increment"
        // would let two senders both take the last slot.
        if (pending.incrementAndGet() > maxPending) {
            pending.decrementAndGet();
            return SubmitResult.full();
        }

        LaneKey key = LaneKey.of(event);
        while (true) {
            Lane lane = lanes.computeIfAbsent(key, Lane::new);
            Lane.AddResult added = lane.add(event, nextSequence::getAndIncrement);
            switch (added.status()) {
                case FIRST:
                    workers.execute(() -> runFront(lane));
                    return SubmitResult.accepted(added.accepted().sequence());
                case QUEUED:
                    return SubmitResult.accepted(added.accepted().sequence());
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

    /** Events accepted but not yet finished. */
    public int pendingCount() {
        return pending.get();
    }

    /** Lanes that still have unfinished events. */
    public int openLaneCount() {
        return lanes.size();
    }

    /** One turn of a lane: process its front event, then finish it. Runs on a worker thread. */
    private void runFront(Lane lane) {
        // Read under the lane's lock, then process with no lock held, so new events can join the lane meanwhile.
        AcceptedEvent event = lane.front();
        ProcessingResult result = attempt(event);
        if (result.outcome().isFailure()) {
            report(event, result);
        }

        if (lane.finishFront()) {
            workers.execute(() -> runFront(lane));
        } else {
            // remove(key, lane) never removes a newer lane that a sender has already put in its place.
            lanes.remove(lane.key(), lane);
        }
        // Last, so that once nothing is pending, every lane has already been removed.
        pending.decrementAndGet();
    }

    /** An exception, or a missing result, counts as a temporary failure, so the lane always moves on. */
    private ProcessingResult attempt(AcceptedEvent event) {
        try {
            return Objects.requireNonNull(processor.process(event, 1), "processor returned no result");
        } catch (Exception e) {
            return ProcessingResult.temporaryFailure("Unexpected error: " + e);
        }
    }

    private void report(AcceptedEvent event, ProcessingResult failure) {
        try {
            failedEvents.handle(event, failure);
        } catch (Exception e) {
            // The handler must not be able to stall the lane, so log it and carry on.
            LOG.log(Level.WARNING, "Failed-event handler threw for " + event.event().tenantId() + "/"
                    + event.event().eventId(), e);
        }
    }
}
