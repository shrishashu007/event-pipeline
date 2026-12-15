package com.engagement.pipeline.processing;

import com.engagement.pipeline.model.AcceptedEvent;

/**
 * Runs one attempt at processing one event.
 *
 * <p>The pipeline guarantees that it never calls this for two events of the same customer at the same time. An
 * implementation may still throw; the pipeline treats that as a temporary failure.
 */
@FunctionalInterface
public interface EventProcessor {

    /**
     * @param attempt the attempt number, starting at 1. It is stored with the record.
     */
    ProcessingResult process(AcceptedEvent event, int attempt) throws Exception;
}
