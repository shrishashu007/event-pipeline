package com.engagement.pipeline.store;

/** What happened when an event was saved. */
public enum SaveResult {

    /** A new record was created. */
    SAVED,

    /**
     * A record already exists with the same sequence number, so this same submission stored it earlier, for
     * example before an error made it run again. It counts as processed, once.
     */
    ALREADY_SAVED,

    /** A record already exists from a different submission of the same event. */
    DUPLICATE
}
