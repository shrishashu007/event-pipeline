package com.engagement.app.web;

import com.engagement.pipeline.model.Channel;
import com.engagement.pipeline.model.EngagementEvent;
import com.engagement.pipeline.model.StoredRecord;
import com.engagement.pipeline.model.TenantConfig;
import java.time.Instant;

/** One stored record as JSON, in the shape of the US10 example. */
public record RecordView(
        long processedNumber,
        long sequence,
        String eventId,
        String tenantId,
        String customerId,
        Channel channel,
        String payload,
        Instant timestamp,
        int attempts,
        TenantConfig tenantConfig) {

    public static RecordView of(StoredRecord record) {
        EngagementEvent e = record.event();
        return new RecordView(record.processedNumber(), record.sequence(), e.eventId(), e.tenantId(),
                e.customerId(), e.channel(), e.payload(), e.timestamp(), record.attempts(), record.tenantConfig());
    }
}
