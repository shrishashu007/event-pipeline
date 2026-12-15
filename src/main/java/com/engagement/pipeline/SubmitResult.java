package com.engagement.pipeline;

/**
 * What the sender is told when it submits an event.
 *
 * @param sequence the accepted event's sequence number, or 0 when it was not accepted
 */
public record SubmitResult(Status status, long sequence) {

    public enum Status {
        /** Queued in its customer's lane. It will be processed later. */
        ACCEPTED,
        /** The pending-event limit was reached. Nothing was queued. */
        FULL,
        /** The pipeline is shutting down. Nothing was queued. */
        SHUTTING_DOWN
    }

    public SubmitResult {
        if (status == Status.ACCEPTED && sequence < 1) {
            throw new IllegalArgumentException("an accepted event needs a sequence number");
        }
        if (status != Status.ACCEPTED && sequence != 0) {
            throw new IllegalArgumentException("a rejected event has no sequence number");
        }
    }

    public static SubmitResult accepted(long sequence) {
        return new SubmitResult(Status.ACCEPTED, sequence);
    }

    public static SubmitResult full() {
        return new SubmitResult(Status.FULL, 0);
    }

    public static SubmitResult shuttingDown() {
        return new SubmitResult(Status.SHUTTING_DOWN, 0);
    }
}
