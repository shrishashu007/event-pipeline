package com.engagement.pipeline.retry;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;

/**
 * A timer that tests control. It records every wait it is asked for. It either runs tasks straight away, or holds
 * them until the test calls {@link #runHeld()}, so a test decides exactly when a wait ends.
 */
public final class ManualRetryTimer implements RetryTimer {

    private final boolean holdTasks;
    private final List<Duration> waits = new ArrayList<>();
    private final List<Runnable> held = new ArrayList<>();

    private ManualRetryTimer(boolean holdTasks) {
        this.holdTasks = holdTasks;
    }

    /** Runs each task as soon as it is scheduled, ignoring the wait. */
    public static ManualRetryTimer immediate() {
        return new ManualRetryTimer(false);
    }

    /** Holds each task until {@link #runHeld()}. */
    public static ManualRetryTimer holding() {
        return new ManualRetryTimer(true);
    }

    @Override
    public void schedule(Duration wait, Runnable task) {
        synchronized (this) {
            waits.add(wait);
            if (holdTasks) {
                held.add(task);
                return;
            }
        }
        task.run();
    }

    /** Runs every task held so far, as if their waits had all ended. */
    public void runHeld() {
        List<Runnable> due;
        synchronized (this) {
            due = new ArrayList<>(held);
            held.clear();
        }
        due.forEach(Runnable::run);
    }

    public synchronized int heldCount() {
        return held.size();
    }

    public synchronized List<Duration> waits() {
        return List.copyOf(waits);
    }
}
