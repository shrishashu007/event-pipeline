package com.engagement.pipeline.processing;

import com.engagement.pipeline.lane.LaneKey;
import com.engagement.pipeline.model.AcceptedEvent;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.random.RandomGenerator;

/**
 * Wraps a processor and makes some attempts fail, to show retries and the DLQ working.
 *
 * <p>A share of first attempts fail; those events then succeed on their second attempt. Customers switched to
 * "always fail" fail on every attempt until switched back. Failures happen before the real processing, so a
 * simulated failure never leaves an event half-stored.
 */
public final class FailureSimulator implements EventProcessor {

    public static final double DEFAULT_FIRST_ATTEMPT_FAILURE_RATE = 0.10;

    private final EventProcessor delegate;
    private final double firstAttemptFailureRate;
    private final RandomGenerator random;
    private final Set<LaneKey> alwaysFailing = ConcurrentHashMap.newKeySet();

    /**
     * @param random must be safe to use from several threads, such as {@link java.util.Random}
     */
    public FailureSimulator(EventProcessor delegate, double firstAttemptFailureRate, RandomGenerator random) {
        this.delegate = Objects.requireNonNull(delegate, "delegate");
        if (firstAttemptFailureRate < 0 || firstAttemptFailureRate > 1) {
            throw new IllegalArgumentException("rate must be between 0 and 1, was " + firstAttemptFailureRate);
        }
        this.firstAttemptFailureRate = firstAttemptFailureRate;
        this.random = Objects.requireNonNull(random, "random");
    }

    /** Makes every attempt for this customer fail. Doing it twice changes nothing. */
    public void alwaysFail(String tenantId, String customerId) {
        alwaysFailing.add(new LaneKey(tenantId, customerId));
    }

    /** Stops making this customer fail. Checked on every attempt, so it applies to events already waiting. */
    public void stopFailing(String tenantId, String customerId) {
        alwaysFailing.remove(new LaneKey(tenantId, customerId));
    }

    @Override
    public ProcessingResult process(AcceptedEvent event, int attempt) throws Exception {
        if (alwaysFailing.contains(LaneKey.of(event.event()))) {
            return ProcessingResult.temporaryFailure("Simulated failure: customer is set to always fail");
        }
        if (attempt == 1 && random.nextDouble() < firstAttemptFailureRate) {
            return ProcessingResult.temporaryFailure("Simulated timeout while loading tenant config");
        }
        return delegate.process(event, attempt);
    }
}
