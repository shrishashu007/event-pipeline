package com.engagement.pipeline;

import java.time.Duration;
import java.util.function.BooleanSupplier;

/** Waits for a condition with a time limit, instead of sleeping for a fixed time and hoping. */
final class Waits {

    private Waits() {}

    /** @return true if the condition became true in time, false if the time ran out */
    static boolean until(BooleanSupplier condition, Duration timeout) throws InterruptedException {
        long deadline = System.nanoTime() + timeout.toNanos();
        while (!condition.getAsBoolean()) {
            if (System.nanoTime() > deadline) {
                return false;
            }
            Thread.sleep(2); // a short pause between checks, not a guess at how long the work takes
        }
        return true;
    }
}
