package com.engagement.app.web;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.engagement.pipeline.model.Channel;
import java.time.Instant;
import java.util.List;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

class EventRequestCheckTest {

    private static List<String> fields(EventRequestCheck.Result result) {
        return result.problems().stream().map(ApiError.Detail::field).toList();
    }

    @Test
    @DisplayName("R2: a valid request becomes an event")
    void validRequest() {
        EventRequestCheck.Result result = EventRequestCheck.check(new EventRequest(
                "evt-1", "acme", "cust-42", "VOICE", "", "2026-12-14T10:15:30Z"));

        assertTrue(result.valid());
        assertEquals(Channel.VOICE, result.event().channel());
        assertEquals("", result.event().payload(), "an empty payload is allowed");
        assertEquals(Instant.parse("2026-12-14T10:15:30Z"), result.event().timestamp());
    }

    @Test
    @DisplayName("R2: every invalid field is reported at once")
    void reportsEveryProblem() {
        EventRequestCheck.Result result = EventRequestCheck.check(new EventRequest(
                " ", "acme", "cust-42", "FAX", "hi", "yesterday"));

        assertFalse(result.valid());
        assertEquals(List.of(
                new ApiError.Detail("eventId", "must not be blank"),
                new ApiError.Detail("channel", "must be CHAT, EMAIL or VOICE"),
                new ApiError.Detail("timestamp", "must be an ISO-8601 time, such as 2026-12-14T10:15:30Z")),
                result.problems());
    }

    @Test
    @DisplayName("R2: an empty request names all six fields")
    void everythingMissing() {
        EventRequestCheck.Result result = EventRequestCheck.check(new EventRequest(null, null, null, null, null, null));

        assertEquals(List.of("eventId", "tenantId", "customerId", "channel", "payload", "timestamp"), fields(result));
    }

    @Test
    @DisplayName("R2: channels must match exactly, and a timestamp with an offset is accepted")
    void channelAndTimestampRules() {
        assertEquals(List.of("channel"), fields(EventRequestCheck.check(
                new EventRequest("e", "t", "c", "chat", "p", "2026-12-14T10:15:30Z"))));
        EventRequestCheck.Result offset = EventRequestCheck.check(
                new EventRequest("e", "t", "c", "EMAIL", "p", "2026-12-14T15:45:30+05:30"));
        assertEquals(Instant.parse("2026-12-14T10:15:30Z"), offset.event().timestamp());
    }
}
