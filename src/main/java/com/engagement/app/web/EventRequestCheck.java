package com.engagement.app.web;

import com.engagement.pipeline.model.Channel;
import com.engagement.pipeline.model.EngagementEvent;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.format.DateTimeParseException;
import java.util.ArrayList;
import java.util.List;

/**
 * Checks an {@link EventRequest} and either builds the event or lists every invalid field. Plain Java, so it is
 * tested without Spring. The tenant isn't checked here: an unknown tenant is accepted and goes to the DLQ.
 */
public final class EventRequestCheck {

    /** Either {@code event} is set and {@code problems} is empty, or the other way round. */
    public record Result(EngagementEvent event, List<ApiError.Detail> problems) {

        public boolean valid() {
            return problems.isEmpty();
        }
    }

    private EventRequestCheck() {}

    public static Result check(EventRequest request) {
        List<ApiError.Detail> problems = new ArrayList<>();
        requireText(request.eventId(), "eventId", problems);
        requireText(request.tenantId(), "tenantId", problems);
        requireText(request.customerId(), "customerId", problems);
        Channel channel = channel(request.channel(), problems);
        if (request.payload() == null) {
            problems.add(new ApiError.Detail("payload", "must not be missing"));
        }
        Instant timestamp = timestamp(request.timestamp(), problems);

        if (!problems.isEmpty()) {
            return new Result(null, List.copyOf(problems));
        }
        EngagementEvent event = new EngagementEvent(request.eventId(), request.tenantId(), request.customerId(),
                channel, request.payload(), timestamp);
        return new Result(event, List.of());
    }

    private static void requireText(String value, String field, List<ApiError.Detail> problems) {
        if (value == null || value.isBlank()) {
            problems.add(new ApiError.Detail(field, "must not be blank"));
        }
    }

    private static Channel channel(String value, List<ApiError.Detail> problems) {
        for (Channel channel : Channel.values()) {
            if (channel.name().equals(value)) {
                return channel;
            }
        }
        problems.add(new ApiError.Detail("channel", "must be CHAT, EMAIL or VOICE"));
        return null;
    }

    private static Instant timestamp(String value, List<ApiError.Detail> problems) {
        if (value != null) {
            try {
                return Instant.parse(value);
            } catch (DateTimeParseException notUtc) {
                try {
                    return OffsetDateTime.parse(value).toInstant(); // also accept an offset, such as +05:30
                } catch (DateTimeParseException ignored) {
                    // reported below
                }
            }
        }
        problems.add(new ApiError.Detail("timestamp", "must be an ISO-8601 time, such as 2026-12-14T10:15:30Z"));
        return null;
    }
}
