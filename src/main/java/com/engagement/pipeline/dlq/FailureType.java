package com.engagement.pipeline.dlq;

/** Tells an operator what to do about a dead-lettered event. */
public enum FailureType {

    /** It kept failing, but might succeed later. Replaying may be enough. */
    TEMPORARY,

    /** It can never succeed as it is. Something must be fixed before replaying. */
    PERMANENT
}
