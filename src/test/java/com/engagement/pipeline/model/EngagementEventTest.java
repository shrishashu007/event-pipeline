package com.engagement.pipeline.model;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.time.Instant;
import java.util.function.Supplier;
import java.util.stream.Stream;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

class EngagementEventTest {

    private static final Instant NOW = Instant.parse("2026-12-14T10:15:30Z");

    static Stream<Arguments> invalidEvents() {
        return Stream.of(
                invalid("eventId", () -> new EngagementEvent(null, "acme", "cust-42", Channel.CHAT, "hi", NOW)),
                invalid("eventId", () -> new EngagementEvent("  ", "acme", "cust-42", Channel.CHAT, "hi", NOW)),
                invalid("tenantId", () -> new EngagementEvent("evt-1", null, "cust-42", Channel.CHAT, "hi", NOW)),
                invalid("tenantId", () -> new EngagementEvent("evt-1", "", "cust-42", Channel.CHAT, "hi", NOW)),
                invalid("customerId", () -> new EngagementEvent("evt-1", "acme", null, Channel.CHAT, "hi", NOW)),
                invalid("customerId", () -> new EngagementEvent("evt-1", "acme", " ", Channel.CHAT, "hi", NOW)),
                invalid("channel", () -> new EngagementEvent("evt-1", "acme", "cust-42", null, "hi", NOW)),
                invalid("payload", () -> new EngagementEvent("evt-1", "acme", "cust-42", Channel.CHAT, null, NOW)),
                invalid("timestamp", () -> new EngagementEvent("evt-1", "acme", "cust-42", Channel.CHAT, "hi", null)));
    }

    private static Arguments invalid(String field, Supplier<EngagementEvent> create) {
        return Arguments.of(field, create);
    }

    @DisplayName("R1: a missing or blank field is rejected, naming the field")
    @ParameterizedTest(name = "{0}")
    @MethodSource("invalidEvents")
    void rejectsMissingOrBlankFields(String field, Supplier<EngagementEvent> create) {
        IllegalArgumentException error = assertThrows(IllegalArgumentException.class, create::get);
        assertEquals(field, error.getMessage().split(" ")[0]);
    }

    @Test
    @DisplayName("R1: an empty payload is allowed")
    void allowsEmptyPayload() {
        EngagementEvent event = new EngagementEvent("evt-1", "acme", "cust-42", Channel.VOICE, "", NOW);
        assertEquals("", event.payload());
    }
}
