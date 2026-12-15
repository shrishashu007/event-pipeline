package com.engagement.pipeline.stats;

import com.engagement.pipeline.model.Channel;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.EnumMap;
import java.util.Map;
import java.util.Objects;

/**
 * Counts new records per channel over a sliding window, in one-second buckets.
 *
 * <p>The buckets form a ring: the bucket for second {@code s} is slot {@code s % windowSeconds}, and a slot that
 * still holds an older second is cleared before it is reused. Recording and reading take a short lock, which is
 * cheap next to processing an event.
 */
public final class ThroughputWindow {

    private final Clock clock;
    private final int windowSeconds;
    private final Instant start;
    private final long[][] counts;      // [channel][slot]
    private final long[] slotSecond;    // which epoch second each slot currently holds

    public ThroughputWindow(Clock clock, Duration window) {
        this.clock = Objects.requireNonNull(clock, "clock");
        if (window.getSeconds() < 1) {
            throw new IllegalArgumentException("window must be at least 1 second, was " + window);
        }
        this.windowSeconds = (int) window.getSeconds();
        this.start = clock.instant();
        this.counts = new long[Channel.values().length][windowSeconds];
        this.slotSecond = new long[windowSeconds];
        java.util.Arrays.fill(slotSecond, Long.MIN_VALUE);
    }

    public synchronized void record(Channel channel) {
        long second = clock.instant().getEpochSecond();
        int slot = (int) Math.floorMod(second, (long) windowSeconds);
        if (slotSecond[slot] != second) {
            for (long[] channelCounts : counts) {
                channelCounts[slot] = 0;
            }
            slotSecond[slot] = second;
        }
        counts[channel.ordinal()][slot]++;
    }

    /**
     * Records per second for each channel over the window. Before a full window has passed since start, the count
     * is divided by the time since start instead, so early numbers aren't understated.
     */
    public synchronized Map<Channel, Double> ratesPerSecond() {
        Instant now = clock.instant();
        long nowSecond = now.getEpochSecond();
        double sinceStart = Duration.between(start, now).toMillis() / 1000.0;
        double seconds = Math.min(windowSeconds, Math.max(1.0, sinceStart));

        Map<Channel, Double> rates = new EnumMap<>(Channel.class);
        for (Channel channel : Channel.values()) {
            long total = 0;
            for (int slot = 0; slot < windowSeconds; slot++) {
                if (slotSecond[slot] > nowSecond - windowSeconds && slotSecond[slot] <= nowSecond) {
                    total += counts[channel.ordinal()][slot];
                }
            }
            rates.put(channel, total / seconds);
        }
        return rates;
    }
}
