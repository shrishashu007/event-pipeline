package com.engagement.pipeline;

/** What an operator is told when they replay a DLQ entry. */
public enum ReplayResult {

    /** Taken out of the DLQ and added to the back of its lane with fresh attempts. */
    REPLAYED,

    /** No such entry, or another request has already replayed it. */
    NOT_FOUND,

    /** The pending-event limit was reached. The entry stays in the DLQ. */
    FULL,

    /** The pipeline is shutting down. The entry stays in the DLQ. */
    SHUTTING_DOWN
}
