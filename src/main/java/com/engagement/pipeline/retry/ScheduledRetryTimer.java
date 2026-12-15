package com.engagement.pipeline.retry;

import java.time.Duration;
import java.util.Objects;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

/** A {@link RetryTimer} backed by a {@link ScheduledExecutorService}. One thread is enough. */
public final class ScheduledRetryTimer implements RetryTimer {

    private final ScheduledExecutorService scheduler;

    public ScheduledRetryTimer(ScheduledExecutorService scheduler) {
        this.scheduler = Objects.requireNonNull(scheduler, "scheduler");
    }

    @Override
    public void schedule(Duration wait, Runnable task) {
        scheduler.schedule(task, wait.toNanos(), TimeUnit.NANOSECONDS);
    }
}
