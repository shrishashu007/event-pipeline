package com.engagement.pipeline.stats;

import com.engagement.pipeline.model.Channel;
import java.util.Collections;
import java.util.EnumMap;
import java.util.Map;

/**
 * The pipeline's numbers at one moment. When nothing is moving,
 * {@code accepted = processed + duplicates + queued + inFlight + dlqSize}.
 */
public record StatsSnapshot(
        long accepted,
        long processed,
        long duplicates,
        long queued,
        long inFlight,
        long retried,
        long deadLettered,
        long dlqSize,
        Map<Channel, Double> throughputPerSecond) {

    public StatsSnapshot {
        throughputPerSecond = Collections.unmodifiableMap(new EnumMap<>(throughputPerSecond));
    }

    /** True when every accepted event is accounted for exactly once. Only meaningful when nothing is moving. */
    public boolean addsUp() {
        return accepted == processed + duplicates + queued + inFlight + dlqSize;
    }
}
