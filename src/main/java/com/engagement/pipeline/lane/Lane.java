package com.engagement.pipeline.lane;

import com.engagement.pipeline.model.AcceptedEvent;
import com.engagement.pipeline.model.EngagementEvent;
import java.util.ArrayDeque;
import java.util.Deque;
import java.util.Objects;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.LongSupplier;

/**
 * One customer's queue of unfinished events.
 *
 * <p>The lock protects only the queue and the {@code closed} flag. It is never held while an event is processed:
 * callers read the front event, release the lock, process it, then call {@link #finishFront()}.
 *
 * <p>The front event stays in the queue while it is being processed. A busy lane is therefore never empty, so
 * only the event that finds the queue empty is told it is {@link AddStatus#FIRST}, and only that caller hands the
 * lane to the worker pool. That is what stops two workers running the same lane.
 *
 * <p>A closed lane is never reopened. Whoever finds it closed must start a new lane.
 */
public final class Lane {

    public enum AddStatus {
        /** The queue was empty: the caller must hand the lane to the worker pool. */
        FIRST,
        /** The lane is already with the pool or being processed. Nothing more to do. */
        QUEUED,
        /** The lane has closed. Nothing was added and no sequence number was used. */
        CLOSED
    }

    /** What happened when an event was added. {@code accepted} is null only when the lane was closed. */
    public record AddResult(AddStatus status, AcceptedEvent accepted) {}

    private final LaneKey key;
    private final ReentrantLock lock = new ReentrantLock();
    private final Deque<AcceptedEvent> queue = new ArrayDeque<>();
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
        lock.lock();
        try {
            if (closed) {
                return new AddResult(AddStatus.CLOSED, null);
            }
            AcceptedEvent accepted = new AcceptedEvent(event, nextSequence.getAsLong());
            boolean wasEmpty = queue.isEmpty();
            queue.addLast(accepted);
            return new AddResult(wasEmpty ? AddStatus.FIRST : AddStatus.QUEUED, accepted);
        } finally {
            lock.unlock();
        }
    }

    /** The event to process next. It stays in the queue until {@link #finishFront()}. */
    public AcceptedEvent front() {
        lock.lock();
        try {
            AcceptedEvent front = queue.peekFirst();
            if (front == null) {
                throw new IllegalStateException("lane " + key + " has no event to process");
            }
            return front;
        } finally {
            lock.unlock();
        }
    }

    /**
     * Removes the front event. If that empties the queue, the lane closes.
     *
     * <p>Checking for an empty queue and closing happen under one lock. If they were separate steps, an event
     * added between them would join a lane that nobody will run again (a lost wakeup, diagram D6).
     *
     * @return true if events remain, so the caller must hand the lane back to the pool; false if the lane closed
     */
    public boolean finishFront() {
        lock.lock();
        try {
            if (queue.pollFirst() == null) {
                throw new IllegalStateException("lane " + key + " has no event to finish");
            }
            if (queue.isEmpty()) {
                closed = true;
                return false;
            }
            return true;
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
