package com.engagement.pipeline.lane;

import com.engagement.pipeline.model.AcceptedEvent;
import com.engagement.pipeline.model.EngagementEvent;
import java.util.ArrayDeque;
import java.util.Deque;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.LongSupplier;
import java.util.function.Supplier;

/**
 * One customer's queue of unfinished events.
 *
 * <p>The lock protects only the queue, the {@code closed} flag and the front event's attempt count. It is never
 * held while an event is processed: callers start an attempt, release the lock, process the event, then either
 * call {@link #finishFront()} or leave the event at the front to be tried again later.
 *
 * <p>The front event stays in the queue while it is processed and while it waits to retry. A lane with work is
 * therefore never empty, so only the event that finds the queue empty is told it is {@link AddStatus#FIRST}, and
 * only that caller hands the lane to the worker pool. That is what stops two workers running the same lane.
 *
 * <p>A closed lane is never reopened. Whoever finds it closed must start a new lane.
 */
public final class Lane {

    public enum AddStatus {
        /** The queue was empty: the caller must hand the lane to the worker pool. */
        FIRST,
        /** The lane is already with the pool, being processed or waiting to retry. Nothing more to do. */
        QUEUED,
        /** The lane has closed. Nothing was added and no sequence number was used. */
        CLOSED
    }

    /** What happened when an event was added. {@code accepted} is null only when the lane was closed. */
    public record AddResult(AddStatus status, AcceptedEvent accepted) {}

    /** The front event and which attempt at it this is, counting from 1. */
    public record Attempt(AcceptedEvent event, int number) {}

    private final LaneKey key;
    private final ReentrantLock lock = new ReentrantLock();
    private final Deque<AcceptedEvent> queue = new ArrayDeque<>();
    private int frontAttempts;
    private boolean closed;

    public Lane(LaneKey key) {
        this.key = Objects.requireNonNull(key, "key");
    }

    public LaneKey key() {
        return key;
    }

    /**
     * Numbers the event and appends it, unless the lane has closed.
     *
     * <p>The sequence number is taken under the lock, in the same step as the append, so the order of numbers in
     * this lane always matches the order of the queue.
     */
    public AddResult add(EngagementEvent event, LongSupplier nextSequence) {
        return append(() -> new AcceptedEvent(event, nextSequence.getAsLong()));
    }

    /** Appends an event that already has a sequence number, such as a replayed one, unless the lane has closed. */
    public AddResult addAccepted(AcceptedEvent accepted) {
        Objects.requireNonNull(accepted, "accepted");
        return append(() -> accepted);
    }

    private AddResult append(Supplier<AcceptedEvent> event) {
        lock.lock();
        try {
            if (closed) {
                return new AddResult(AddStatus.CLOSED, null);
            }
            AcceptedEvent accepted = event.get();
            boolean wasEmpty = queue.isEmpty();
            queue.addLast(accepted);
            return new AddResult(wasEmpty ? AddStatus.FIRST : AddStatus.QUEUED, accepted);
        } finally {
            lock.unlock();
        }
    }

    /**
     * Starts the next attempt at the front event. The event stays in the queue until {@link #finishFront()}, and
     * the count carries over the wait between attempts.
     */
    public Attempt startAttempt() {
        lock.lock();
        try {
            AcceptedEvent front = queue.peekFirst();
            if (front == null) {
                throw new IllegalStateException("lane " + key + " has no event to process");
            }
            frontAttempts++;
            return new Attempt(front, frontAttempts);
        } finally {
            lock.unlock();
        }
    }

    /**
     * Removes the front event. If that empties the queue, the lane closes.
     *
     * <p>Checking for an empty queue and closing happen under one lock. If they were separate steps, an event
     * added between them could be stranded or run alongside another (a lost wakeup, diagram D6).
     *
     * @return true if events remain, so the caller must hand the lane back to the pool; false if the lane closed
     */
    public boolean finishFront() {
        lock.lock();
        try {
            if (queue.pollFirst() == null) {
                throw new IllegalStateException("lane " + key + " has no event to finish");
            }
            frontAttempts = 0; // the next event, including a replayed one, starts with fresh attempts
            if (queue.isEmpty()) {
                closed = true;
                return false;
            }
            return true;
        } finally {
            lock.unlock();
        }
    }

    /** The events not yet finished, front first. */
    public List<AcceptedEvent> unfinished() {
        lock.lock();
        try {
            return List.copyOf(queue);
        } finally {
            lock.unlock();
        }
    }

    public boolean isClosed() {
        lock.lock();
        try {
            return closed;
        } finally {
            lock.unlock();
        }
    }
}
