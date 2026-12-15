package com.engagement.pipeline.lane;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.engagement.pipeline.lane.Lane.AddResult;
import com.engagement.pipeline.lane.Lane.AddStatus;
import com.engagement.pipeline.model.AcceptedEvent;
import com.engagement.pipeline.model.Channel;
import com.engagement.pipeline.model.EngagementEvent;
import java.time.Instant;
import java.util.List;
import java.util.concurrent.atomic.AtomicLong;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

class LaneTest {

    private final Lane lane = new Lane(new LaneKey("acme", "cust-42"));
    private final AtomicLong sequences = new AtomicLong(1);

    private static EngagementEvent event(String eventId) {
        return new EngagementEvent(eventId, "acme", "cust-42", Channel.CHAT, "hi", Instant.EPOCH);
    }

    private AddResult add(String eventId) {
        return lane.add(event(eventId), sequences::getAndIncrement);
    }

    @Test
    @DisplayName("R2: the first event in an empty lane is FIRST, later ones are QUEUED, with rising sequence numbers")
    void firstEventHandsTheLaneOver() {
        AddResult first = add("evt-1");
        AddResult second = add("evt-2");

        assertEquals(AddStatus.FIRST, first.status());
        assertEquals(AddStatus.QUEUED, second.status());
        assertEquals(1, first.accepted().sequence());
        assertEquals(2, second.accepted().sequence());
    }

    @Test
    @DisplayName("R8: the front event stays in the queue while it runs, so a new event is QUEUED, not FIRST")
    void busyLaneIsNeverEmpty() {
        add("evt-1");
        assertEquals("evt-1", lane.startAttempt().event().event().eventId());

        assertEquals(AddStatus.QUEUED, add("evt-2").status());
    }

    @Test
    @DisplayName("R9: finishing the last event closes the lane")
    void finishingTheLastEventCloses() {
        add("evt-1");
        add("evt-2");

        assertTrue(lane.finishFront(), "one event left");
        assertEquals("evt-2", lane.startAttempt().event().event().eventId());
        assertFalse(lane.isClosed());

        assertFalse(lane.finishFront(), "queue is now empty");
        assertTrue(lane.isClosed());
    }

    @Test
    @DisplayName("R8, R9: a closed lane refuses new events without using a sequence number")
    void closedLaneRefusesEvents() {
        add("evt-1");
        lane.finishFront();

        AddResult refused = add("evt-2");

        assertEquals(AddStatus.CLOSED, refused.status());
        assertNull(refused.accepted());
        assertEquals(2, sequences.get(), "no sequence number was taken");
    }

    @Test
    @DisplayName("Stage 3 R1: attempts at the front event are counted across retries, and reset for the next event")
    void countsAttemptsOfTheFrontEvent() {
        add("evt-1");
        add("evt-2");

        assertEquals(1, lane.startAttempt().number());
        assertEquals(2, lane.startAttempt().number(), "a retry of the same event");
        lane.finishFront();

        Lane.Attempt next = lane.startAttempt();
        assertEquals("evt-2", next.event().event().eventId());
        assertEquals(1, next.number());
    }

    @Test
    @DisplayName("Stage 3 R12: a replayed event keeps its sequence number and doesn't use a new one")
    void addsAnAlreadyNumberedEvent() {
        add("evt-2");
        AddResult replayed = lane.addAccepted(new AcceptedEvent(event("evt-1"), 318));

        assertEquals(AddStatus.QUEUED, replayed.status());
        assertEquals(318, replayed.accepted().sequence());
        assertEquals(2, sequences.get(), "no sequence number was taken");
    }

    @Test
    @DisplayName("Stage 3 R12: a closed lane refuses a replayed event too")
    void closedLaneRefusesReplayedEvent() {
        add("evt-1");
        lane.finishFront();

        assertEquals(AddStatus.CLOSED, lane.addAccepted(new AcceptedEvent(event("evt-0"), 7)).status());
    }

    @Test
    @DisplayName("Stage 3 R18: lists unfinished events, front first")
    void listsUnfinishedEvents() {
        add("evt-1");
        add("evt-2");
        lane.startAttempt();

        assertEquals(List.of("evt-1", "evt-2"), lane.unfinished().stream().map(e -> e.event().eventId()).toList());
    }
}
