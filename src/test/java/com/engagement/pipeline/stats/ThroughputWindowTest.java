package com.engagement.pipeline.stats;

import static org.junit.jupiter.api.Assertions.assertEquals;

import com.engagement.pipeline.model.Channel;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneId;
import java.time.ZoneOffset;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

class ThroughputWindowTest {

    /** A clock the test moves forward by hand. */
    static final class TestClock extends Clock {
        private Instant now = Instant.parse("2026-12-14T10:00:00Z");

        void advance(Duration by) {
            now = now.plus(by);
        }

        @Override
        public ZoneId getZone() {
            return ZoneOffset.UTC;
        }

        @Override
        public Clock withZone(ZoneId zone) {
            return this;
        }

        @Override
        public Instant instant() {
            return now;
        }
    }

    private final TestClock clock = new TestClock();
    private final ThroughputWindow window = new ThroughputWindow(clock, Duration.ofSeconds(60));

    private void record(Channel channel, int times) {
        for (int i = 0; i < times; i++) {
            window.record(channel);
        }
    }

    @Test
    @DisplayName("R7: every channel is reported, with 0 when it has no records")
    void everyChannelAppears() {
        record(Channel.CHAT, 5);
        clock.advance(Duration.ofSeconds(59)); // still inside the 60-second window

        assertEquals(5 / 59.0, window.ratesPerSecond().get(Channel.CHAT), 1e-9);
        assertEquals(0.0, window.ratesPerSecond().get(Channel.EMAIL));
        assertEquals(0.0, window.ratesPerSecond().get(Channel.VOICE));
    }

    @Test
    @DisplayName("R7: over a full window, the rate is records in the last 60 seconds divided by 60")
    void fullWindow() {
        for (int second = 0; second < 120; second++) {
            record(Channel.EMAIL, 2);
            clock.advance(Duration.ofSeconds(1));
        }
        clock.advance(Duration.ofMillis(-1)); // still inside the last recorded second

        assertEquals(2.0, window.ratesPerSecond().get(Channel.EMAIL), 1e-9);
    }

    @Test
    @DisplayName("R7: records older than the window no longer count")
    void oldRecordsExpire() {
        record(Channel.VOICE, 30);
        clock.advance(Duration.ofSeconds(61));

        assertEquals(0.0, window.ratesPerSecond().get(Channel.VOICE));
    }

    @Test
    @DisplayName("R7: before a full window has passed, the rate uses the time since start")
    void shortUptime() {
        record(Channel.CHAT, 20);
        clock.advance(Duration.ofSeconds(10));

        assertEquals(2.0, window.ratesPerSecond().get(Channel.CHAT), 1e-9);
    }

    @Test
    @DisplayName("R7: within the first second, the rate is divided by 1 second, not by almost nothing")
    void firstSecond() {
        record(Channel.CHAT, 3);

        assertEquals(3.0, window.ratesPerSecond().get(Channel.CHAT), 1e-9);
    }
}
