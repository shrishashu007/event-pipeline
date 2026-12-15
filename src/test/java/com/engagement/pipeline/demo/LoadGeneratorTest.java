package com.engagement.pipeline.demo;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import com.engagement.pipeline.SubmitResult;
import com.engagement.pipeline.demo.LoadGenerator.Problem;
import com.engagement.pipeline.model.Channel;
import com.engagement.pipeline.model.EngagementEvent;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

class LoadGeneratorTest {

    private static final Clock CLOCK = Clock.fixed(Instant.parse("2026-12-14T10:00:00Z"), ZoneOffset.UTC);

    private final List<EngagementEvent> sent = new ArrayList<>();
    private long sequence = 1;

    private LoadGenerator generator(long seed) {
        return new LoadGenerator(event -> {
            sent.add(event);
            return SubmitResult.accepted(sequence++);
        }, "acme", new Random(seed), CLOCK);
    }

    @Test
    @DisplayName("R14: 1,000 events with 5% duplicates gives 1,050 submissions over the requested customers")
    void submitsEventsAndCopies() {
        LoadResult result = generator(42).run(1_000, 50, 5);

        assertEquals(new LoadResult(1_050, 0), result);
        assertEquals(1_050, sent.size());
        assertEquals(1_000, sent.stream().map(EngagementEvent::eventId).distinct().count());
        assertEquals(50, sent.stream().map(EngagementEvent::customerId).distinct().count());
        assertEquals(Set.of("acme"), new HashSet<>(sent.stream().map(EngagementEvent::tenantId).toList()));
    }

    @Test
    @DisplayName("R14: each copy is sent straight after its original")
    void copiesFollowTheirOriginal() {
        generator(42).run(1_000, 50, 5);

        Set<String> seen = new HashSet<>();
        for (int i = 0; i < sent.size(); i++) {
            String id = sent.get(i).eventId();
            if (!seen.add(id)) {
                assertEquals(id, sent.get(i - 1).eventId(), "copy at position " + i);
                assertEquals(sent.get(i - 1), sent.get(i), "a copy is identical");
            }
        }
    }

    @Test
    @DisplayName("R14: each customer's payloads are numbered in the order they are sent")
    void payloadsAreNumberedPerCustomer() {
        generator(42).run(300, 7, 10);

        Map<String, Integer> last = new HashMap<>();
        Set<String> seen = new HashSet<>();
        for (EngagementEvent event : sent) {
            if (!seen.add(event.eventId())) {
                continue; // a copy repeats its original's payload
            }
            int number = last.merge(event.customerId(), 1, Integer::sum);
            assertEquals(event.customerId() + " #" + number, event.payload());
        }
    }

    @Test
    @DisplayName("R14: channels rotate, and the same seed picks the same copies")
    void channelsRotateAndSeedRepeats() {
        generator(7).run(9, 3, 0);
        assertEquals(List.of(Channel.CHAT, Channel.EMAIL, Channel.VOICE),
                sent.subList(0, 3).stream().map(EngagementEvent::channel).toList());

        sent.clear();
        generator(99).run(200, 10, 20);
        List<String> first = sent.stream().map(EngagementEvent::eventId).toList();
        sent.clear();
        generator(99).run(200, 10, 20);
        List<String> second = sent.stream().map(EngagementEvent::eventId).toList();

        assertEquals(first, second);
    }

    @Test
    @DisplayName("R14: refused submissions are counted as rejected")
    void countsRejections() {
        int[] calls = {0};
        LoadGenerator generator = new LoadGenerator(
                event -> ++calls[0] <= 3 ? SubmitResult.accepted(calls[0]) : SubmitResult.full(),
                "acme", new Random(1), CLOCK);

        assertEquals(new LoadResult(3, 7), generator.run(10, 2, 0));
    }

    @Test
    @DisplayName("R15: numbers outside the limits are each named")
    void namesEachProblem() {
        assertEquals(List.of(), LoadGenerator.check(10_000, 10_000, 100));
        assertEquals(List.of(
                        new Problem("events", "must be between 1 and 10000"),
                        new Problem("customers", "must be between 1 and the number of events"),
                        new Problem("duplicatePercent", "must be between 0 and 100")),
                LoadGenerator.check(0, 0, 101));
        assertEquals(List.of(new Problem("events", "must be between 1 and 10000")),
                LoadGenerator.check(10_001, 5, 5));
        assertEquals(List.of(new Problem("customers", "must be between 1 and the number of events")),
                LoadGenerator.check(5, 6, 5));
        assertEquals(3, LoadGenerator.check(null, null, null).size());
        assertThrows(IllegalArgumentException.class, () -> generator(1).run(0, 1, 0));
    }
}
