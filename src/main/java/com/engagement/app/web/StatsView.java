package com.engagement.app.web;

import com.engagement.pipeline.model.Channel;
import com.engagement.pipeline.stats.StatsSnapshot;
import java.util.LinkedHashMap;
import java.util.Map;

/** {@code GET /stats} as JSON, in the shape of the US8 example. */
public record StatsView(
        long accepted,
        long processed,
        long duplicates,
        long queued,
        long inFlight,
        long retried,
        long deadLettered,
        long dlqSize,
        Map<String, Double> throughputPerSecond) {

    public static StatsView of(StatsSnapshot s) {
        Map<String, Double> throughput = new LinkedHashMap<>();
        for (Channel channel : Channel.values()) {
            double rate = s.throughputPerSecond().getOrDefault(channel, 0.0);
            throughput.put(channel.name(), Math.round(rate * 100) / 100.0);
        }
        return new StatsView(s.accepted(), s.processed(), s.duplicates(), s.queued(), s.inFlight(), s.retried(),
                s.deadLettered(), s.dlqSize(), throughput);
    }
}
