package com.engagement.pipeline.retry;

import java.time.Duration;
import java.util.Objects;
import java.util.Optional;
import java.util.random.RandomGenerator;

/**
 * How many attempts an event gets, and how long to wait between them.
 *
 * <p>Each wait is double the one before, so a struggling dependency gets more room each time. A random extra of up
 * to {@code maxExtra} stops many events that failed together from all retrying at the same instant.
 */
public final class RetryPolicy {

    public static final int DEFAULT_MAX_ATTEMPTS = 3;
    public static final Duration DEFAULT_FIRST_WAIT = Duration.ofMillis(200);
    public static final double DEFAULT_MAX_EXTRA = 0.2;

    private final int maxAttempts;
    private final Duration firstWait;
    private final double maxExtra;
    private final RandomGenerator random;

    /**
     * @param random must be safe to use from several threads, such as {@link java.util.Random}
     */
    public RetryPolicy(int maxAttempts, Duration firstWait, double maxExtra, RandomGenerator random) {
        if (maxAttempts < 1) {
            throw new IllegalArgumentException("maxAttempts must be at least 1, was " + maxAttempts);
        }
        if (firstWait.isNegative()) {
            throw new IllegalArgumentException("firstWait must not be negative, was " + firstWait);
        }
        if (maxExtra < 0 || maxExtra > 1) {
            throw new IllegalArgumentException("maxExtra must be between 0 and 1, was " + maxExtra);
        }
        this.maxAttempts = maxAttempts;
        this.firstWait = firstWait;
        this.maxExtra = maxExtra;
        this.random = Objects.requireNonNull(random, "random");
    }

    /** 3 attempts, waiting about 200 ms and then about 400 ms, plus up to 20% extra. */
    public static RetryPolicy defaults(RandomGenerator random) {
        return new RetryPolicy(DEFAULT_MAX_ATTEMPTS, DEFAULT_FIRST_WAIT, DEFAULT_MAX_EXTRA, random);
    }

    public int maxAttempts() {
        return maxAttempts;
    }

    /**
     * The wait before trying again after attempt {@code failedAttempt} failed, or empty if no attempts are left.
     */
    public Optional<Duration> waitAfterFailedAttempt(int failedAttempt) {
        if (failedAttempt < 1) {
            throw new IllegalArgumentException("attempts start at 1, was " + failedAttempt);
        }
        if (failedAttempt >= maxAttempts) {
            return Optional.empty();
        }
        long base = firstWait.toNanos() << (failedAttempt - 1);
        long extra = (long) (base * maxExtra * random.nextDouble());
        return Optional.of(Duration.ofNanos(base + extra));
    }
}
