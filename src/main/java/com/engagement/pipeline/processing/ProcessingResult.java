package com.engagement.pipeline.processing;

import java.util.Objects;

/**
 * The outcome of one attempt. A failure always has a reason, so an operator can later see why it failed.
 */
public record ProcessingResult(Outcome outcome, String reason) {

    public ProcessingResult {
        Objects.requireNonNull(outcome, "outcome");
        if (outcome.isFailure() && (reason == null || reason.isBlank())) {
            throw new IllegalArgumentException("a failure needs a reason");
        }
    }

    public static ProcessingResult of(Outcome outcome) {
        return new ProcessingResult(outcome, null);
    }

    public static ProcessingResult temporaryFailure(String reason) {
        return new ProcessingResult(Outcome.TEMPORARY_FAILURE, reason);
    }

    public static ProcessingResult permanentFailure(String reason) {
        return new ProcessingResult(Outcome.PERMANENT_FAILURE, reason);
    }
}
