package com.engagement.pipeline.dlq;

import com.engagement.pipeline.model.AcceptedEvent;
import java.time.Instant;
import java.util.Objects;

/**
 * An event the pipeline gave up on, with what an operator needs to decide what to do.
 *
 * @param event    the event with its original sequence number, which a replay keeps
 * @param attempts the attempts used before giving up
 */
public record DeadLetter(
        String id,
        AcceptedEvent event,
        String reason,
        FailureType failureType,
        int attempts,
        Instant failedAt) {

    public DeadLetter {
        Objects.requireNonNull(id, "id");
        Objects.requireNonNull(event, "event");
        Objects.requireNonNull(reason, "reason");
        Objects.requireNonNull(failureType, "failureType");
        Objects.requireNonNull(failedAt, "failedAt");
        if (attempts < 1) {
            throw new IllegalArgumentException("attempts must be at least 1, was " + attempts);
        }
    }
}
