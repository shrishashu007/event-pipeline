package com.engagement.pipeline.stats;

import com.engagement.pipeline.model.Channel;
import com.engagement.pipeline.processing.Outcome;
import java.time.Clock;
import java.time.Duration;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.LongAdder;

/**
 * Live counters, updated by the pipeline at each step of an event's life.
 *
 * <p>Each number is updated atomically on its own, but no lock ties them together, so reading them never pauses
 * the pipeline. A snapshot taken while events are moving may therefore disagree briefly; once work has finished,
 * every accepted event is counted in exactly one place.
 */
public final class PipelineStats {

    private final LongAdder accepted = new LongAdder();
    private final LongAdder processed = new LongAdder();
    private final LongAdder duplicates = new LongAdder();
    private final LongAdder retried = new LongAdder();
    private final LongAdder deadLettered = new LongAdder();
    private final AtomicLong queued = new AtomicLong();
    private final AtomicLong inFlight = new AtomicLong();
    private final ThroughputWindow throughput;

    public PipelineStats(Clock clock, Duration throughputWindow) {
        this.throughput = new ThroughputWindow(clock, throughputWindow);
    }

    /** A sender's event was accepted. */
    public void onAccepted() {
        accepted.increment();
        queued.incrementAndGet();
    }

    /** A DLQ entry was replayed. It moves from the DLQ back to queued, and is not accepted a second time. */
    public void onReplayed() {
        queued.incrementAndGet();
    }

    /** The first attempt at an event (or at a replayed event) started. */
    public void onFirstAttemptStarted() {
        queued.decrementAndGet();
        inFlight.incrementAndGet();
    }

    public void onRetryScheduled() {
        retried.increment();
    }

    /** The event left its lane: stored, ignored as a duplicate, or moved to the DLQ. */
    public void onFinished(Outcome outcome, Channel channel) {
        switch (outcome) {
            case SAVED -> {
                processed.increment();
                throughput.record(channel);
            }
            // Found its own record after an error: processed, but not a new record, so not in throughput.
            case ALREADY_SAVED -> processed.increment();
            case DUPLICATE -> duplicates.increment();
            case TEMPORARY_FAILURE, PERMANENT_FAILURE -> deadLettered.increment();
        }
        inFlight.decrementAndGet();
    }

    public StatsSnapshot snapshot(int dlqSize) {
        return new StatsSnapshot(
                accepted.sum(),
                processed.sum(),
                duplicates.sum(),
                queued.get(),
                inFlight.get(),
                retried.sum(),
                deadLettered.sum(),
                dlqSize,
                throughput.ratesPerSecond());
    }
}
