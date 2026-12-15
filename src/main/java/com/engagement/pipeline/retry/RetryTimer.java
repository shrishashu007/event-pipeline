package com.engagement.pipeline.retry;

import java.time.Duration;

/**
 * Runs a task after a wait.
 *
 * <p>This is what lets a worker give up its thread while an event waits to retry: the worker hands the wait to the
 * timer and moves on to another lane. The task the pipeline schedules only hands a lane back to the worker pool,
 * so the timer's own thread never processes events.
 */
@FunctionalInterface
public interface RetryTimer {

    void schedule(Duration wait, Runnable task);
}
