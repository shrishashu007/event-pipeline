package com.engagement.pipeline.processing;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.engagement.pipeline.model.AcceptedEvent;
import com.engagement.pipeline.model.Channel;
import com.engagement.pipeline.model.EngagementEvent;
import java.time.Instant;
import java.util.Random;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

class FailureSimulatorTest {

    private static final EventProcessor ALWAYS_SAVES = (event, attempt) -> ProcessingResult.of(Outcome.SAVED);

    private static AcceptedEvent accepted(String tenantId, String customerId, String eventId) {
        return new AcceptedEvent(
                new EngagementEvent(eventId, tenantId, customerId, Channel.CHAT, "hi", Instant.EPOCH), 1);
    }

    @Test
    @DisplayName("R7: at the default rate about 10% of first attempts fail, and every one succeeds on attempt 2")
    void failsAboutTenPercentOfFirstAttempts() throws Exception {
        FailureSimulator simulator = new FailureSimulator(
                ALWAYS_SAVES, FailureSimulator.DEFAULT_FIRST_ATTEMPT_FAILURE_RATE, new Random(42));

        int failed = 0;
        for (int i = 0; i < 10_000; i++) {
            AcceptedEvent event = accepted("acme", "cust-" + (i % 50), "evt-" + i);
            ProcessingResult first = simulator.process(event, 1);
            if (first.outcome() == Outcome.TEMPORARY_FAILURE) {
                failed++;
                assertEquals(Outcome.SAVED, simulator.process(event, 2).outcome(), "attempt 2 of evt-" + i);
            }
        }

        assertTrue(failed >= 900 && failed <= 1_100, failed + " of 10,000 failed");
    }

    @Test
    @DisplayName("R8: a customer set to always fail fails every attempt; others, and other tenants, don't")
    void alwaysFailingCustomer() throws Exception {
        FailureSimulator simulator = new FailureSimulator(ALWAYS_SAVES, 0.0, new Random(1));
        simulator.alwaysFail("acme", "cust-42");
        simulator.alwaysFail("acme", "cust-42"); // twice changes nothing

        for (int attempt = 1; attempt <= 3; attempt++) {
            assertEquals(Outcome.TEMPORARY_FAILURE,
                    simulator.process(accepted("acme", "cust-42", "evt-1"), attempt).outcome());
        }
        assertEquals(Outcome.SAVED, simulator.process(accepted("acme", "cust-7", "evt-2"), 1).outcome());
        assertEquals(Outcome.SAVED, simulator.process(accepted("globex", "cust-42", "evt-3"), 1).outcome());
    }

    @Test
    @DisplayName("R8: once switched off, the next attempt succeeds")
    void switchingOffTakesEffectAtTheNextAttempt() throws Exception {
        FailureSimulator simulator = new FailureSimulator(ALWAYS_SAVES, 0.0, new Random(1));
        simulator.alwaysFail("acme", "cust-42");
        assertEquals(Outcome.TEMPORARY_FAILURE,
                simulator.process(accepted("acme", "cust-42", "evt-1"), 1).outcome());

        simulator.stopFailing("acme", "cust-42");

        assertEquals(Outcome.SAVED, simulator.process(accepted("acme", "cust-42", "evt-1"), 2).outcome());
    }
}
