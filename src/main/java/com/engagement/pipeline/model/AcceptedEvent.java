package com.engagement.pipeline.model;

import java.util.Objects;

/**
 * An event after the pipeline has accepted it.
 *
 * <p>{@code sequence} records the order of acceptance. It never changes, even when the event is retried or
 * replayed, which is how a stored record can show that it ran late.
 */
public record AcceptedEvent(EngagementEvent event, long sequence) {

    public AcceptedEvent {
        Objects.requireNonNull(event, "event");
        if (sequence < 1) {
            throw new IllegalArgumentException("sequence must be positive, was " + sequence);
        }
    }
}
