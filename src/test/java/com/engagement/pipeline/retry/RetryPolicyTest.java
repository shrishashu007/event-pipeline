package com.engagement.pipeline.retry;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.time.Duration;
import java.util.Optional;
import java.util.random.RandomGenerator;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

class RetryPolicyTest {

    /** A random source that always returns the same value, so the extra wait is predictable. */
    private static RandomGenerator fixed(double value) {
        return new RandomGenerator() {
            @Override
            public long nextLong() {
                throw new UnsupportedOperationException();
            }

            @Override
            public double nextDouble() {
                return value;
            }
        };
    }

    @Test
    @DisplayName("R2: with no random extra, the waits are exactly 200 ms and then 400 ms")
    void waitsDoubleEachTime() {
        RetryPolicy policy = RetryPolicy.defaults(fixed(0.0));

        assertEquals(Optional.of(Duration.ofMillis(200)), policy.waitAfterFailedAttempt(1));
        assertEquals(Optional.of(Duration.ofMillis(400)), policy.waitAfterFailedAttempt(2));
    }

    @Test
    @DisplayName("R2: with the largest random extra, the waits stay under 240 ms and 480 ms")
    void extraIsAtMostTwentyPercent() {
        RetryPolicy policy = RetryPolicy.defaults(fixed(Math.nextDown(1.0)));

        Duration first = policy.waitAfterFailedAttempt(1).orElseThrow();
        Duration second = policy.waitAfterFailedAttempt(2).orElseThrow();

        assertTrue(first.compareTo(Duration.ofMillis(239)) > 0 && first.compareTo(Duration.ofMillis(240)) < 0, "" + first);
        assertTrue(second.compareTo(Duration.ofMillis(479)) > 0 && second.compareTo(Duration.ofMillis(480)) < 0, "" + second);
    }

    @Test
    @DisplayName("R3: 3 attempts in total, so there is no wait after the third")
    void noWaitAfterTheLastAttempt() {
        RetryPolicy policy = RetryPolicy.defaults(fixed(0.5));

        assertEquals(3, policy.maxAttempts());
        assertEquals(Optional.empty(), policy.waitAfterFailedAttempt(3));
    }

    @Test
    @DisplayName("R2: invalid settings are refused")
    void rejectsInvalidSettings() {
        assertThrows(IllegalArgumentException.class, () -> new RetryPolicy(0, Duration.ZERO, 0, fixed(0)));
        assertThrows(IllegalArgumentException.class, () -> new RetryPolicy(3, Duration.ofMillis(-1), 0, fixed(0)));
        assertThrows(IllegalArgumentException.class, () -> new RetryPolicy(3, Duration.ZERO, 1.5, fixed(0)));
    }
}
