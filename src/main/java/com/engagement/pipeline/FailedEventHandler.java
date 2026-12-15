package com.engagement.pipeline;

import com.engagement.pipeline.model.AcceptedEvent;
import com.engagement.pipeline.processing.ProcessingResult;

/**
 * Receives an event whose attempt failed, so that a failure is never dropped silently.
 *
 * <p>In stage 2 the event has finished when this is called. Stage 3 replaces this step with retries and the DLQ.
 */
@FunctionalInterface
public interface FailedEventHandler {

    void handle(AcceptedEvent event, ProcessingResult failure);
}
