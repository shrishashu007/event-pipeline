package com.engagement.app.web;

import com.engagement.pipeline.EventPipeline;
import com.engagement.pipeline.SubmitResult;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RestController;

/** {@code POST /events}: checks the event, queues it and answers at once, without waiting for processing. */
@RestController
public class EventController {

    public record Accepted(String eventId, String status) {}

    private final EventPipeline pipeline;

    public EventController(EventPipeline pipeline) {
        this.pipeline = pipeline;
    }

    @PostMapping("/events")
    public ResponseEntity<?> submit(@RequestBody EventRequest request) {
        EventRequestCheck.Result checked = EventRequestCheck.check(request);
        if (!checked.valid()) {
            return ResponseEntity.badRequest().body(ApiError.of("INVALID_EVENT", checked.problems()));
        }
        SubmitResult result = pipeline.submit(checked.event());
        return switch (result.status()) {
            case ACCEPTED -> ResponseEntity.status(HttpStatus.ACCEPTED)
                    .body(new Accepted(checked.event().eventId(), "ACCEPTED"));
            case FULL -> unavailable("PENDING_LIMIT_REACHED");
            case SHUTTING_DOWN -> unavailable("SHUTTING_DOWN");
        };
    }

    static ResponseEntity<?> unavailable(String code) {
        return ResponseEntity.status(HttpStatus.SERVICE_UNAVAILABLE).body(ApiError.of(code));
    }
}
