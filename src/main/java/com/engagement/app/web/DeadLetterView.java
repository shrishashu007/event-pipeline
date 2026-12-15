package com.engagement.app.web;

import com.engagement.pipeline.dlq.DeadLetter;
import com.engagement.pipeline.dlq.FailureType;
import com.engagement.pipeline.model.Channel;
import com.engagement.pipeline.model.EngagementEvent;
import java.time.Instant;

/** One DLQ entry as JSON, in the shape of the US6 example. */
public record DeadLetterView(
        String id,
        EventView event,
        long sequence,
        String reason,
        FailureType failureType,
        int attempts,
        Instant failedAt) {

    /** The event exactly as the sender gave it. */
    public record EventView(
            String eventId, String tenantId, String customerId, Channel channel, String payload, Instant timestamp) {

        static EventView of(EngagementEvent e) {
            return new EventView(e.eventId(), e.tenantId(), e.customerId(), e.channel(), e.payload(), e.timestamp());
        }
    }

    public static DeadLetterView of(DeadLetter entry) {
        return new DeadLetterView(entry.id(), EventView.of(entry.event().event()), entry.event().sequence(),
                entry.reason(), entry.failureType(), entry.attempts(), entry.failedAt());
    }
}
