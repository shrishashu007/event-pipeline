package com.engagement.pipeline.dlq;

import com.engagement.pipeline.model.AcceptedEvent;
import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.ConcurrentNavigableMap;
import java.util.concurrent.ConcurrentSkipListMap;
import java.util.concurrent.atomic.AtomicLong;

/** Events the pipeline gave up on, kept in memory in the order they failed. */
public final class DeadLetterQueue {

    private static final String ID_PREFIX = "dlq-";

    // Keyed by a rising number, so iterating gives the oldest failure first.
    private final ConcurrentNavigableMap<Long, DeadLetter> entries = new ConcurrentSkipListMap<>();
    private final AtomicLong nextNumber = new AtomicLong(1);

    public DeadLetter add(AcceptedEvent event, String reason, FailureType failureType, int attempts, Instant failedAt) {
        long number = nextNumber.getAndIncrement();
        DeadLetter entry = new DeadLetter(ID_PREFIX + number, event, reason, failureType, attempts, failedAt);
        entries.put(number, entry);
        return entry;
    }

    /** Every entry, oldest failure first. */
    public List<DeadLetter> list() {
        return List.copyOf(entries.values());
    }

    public int size() {
        return entries.size();
    }

    /**
     * Removes an entry and returns it, or returns empty if there is no such entry.
     *
     * <p>{@code remove} finds and removes in one atomic step. A separate "get, then remove" would let two
     * simultaneous replays both find the entry, and the event would run twice.
     */
    public Optional<DeadLetter> take(String id) {
        Long number = parse(id);
        return number == null ? Optional.empty() : Optional.ofNullable(entries.remove(number));
    }

    private static Long parse(String id) {
        if (id == null || !id.startsWith(ID_PREFIX)) {
            return null;
        }
        try {
            return Long.parseLong(id.substring(ID_PREFIX.length()));
        } catch (NumberFormatException e) {
            return null;
        }
    }
}
