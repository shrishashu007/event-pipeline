package com.engagement.pipeline;

import com.engagement.pipeline.dlq.DeadLetter;
import com.engagement.pipeline.model.AcceptedEvent;
import java.util.List;

/**
 * What happened when the pipeline shut down.
 *
 * @param completed   true if every pending event finished before the time limit
 * @param unfinished  events still pending at the time limit, in order of sequence number
 * @param deadLetters DLQ entries, which are lost when the process stops
 */
public record ShutdownReport(boolean completed, List<AcceptedEvent> unfinished, List<DeadLetter> deadLetters) {

    public ShutdownReport {
        unfinished = List.copyOf(unfinished);
        deadLetters = List.copyOf(deadLetters);
    }
}
