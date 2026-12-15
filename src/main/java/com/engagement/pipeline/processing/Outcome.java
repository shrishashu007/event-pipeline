package com.engagement.pipeline.processing;

/** How one attempt at processing an event ended. */
public enum Outcome {

    /** Stored as a new record. */
    SAVED,

    /** This same submission had already stored it, so it counts as processed once. */
    ALREADY_SAVED,

    /** Another submission of the same event was stored first. */
    DUPLICATE,

    /** May succeed if tried again. Unexpected errors are treated this way too. */
    TEMPORARY_FAILURE,

    /** Can never succeed as it is, such as an event for an unknown tenant. */
    PERMANENT_FAILURE;

    public boolean isFailure() {
        return this == TEMPORARY_FAILURE || this == PERMANENT_FAILURE;
    }
}
