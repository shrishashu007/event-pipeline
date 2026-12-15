package com.engagement.app.web;

import com.engagement.pipeline.EventPipeline;
import com.engagement.pipeline.ReplayResult;
import com.engagement.pipeline.dlq.DeadLetter;
import com.engagement.pipeline.dlq.DeadLetterQueue;
import java.util.List;
import java.util.Optional;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RestController;

/** {@code GET /dlq} and {@code POST /dlq/{id}/replay}. */
@RestController
public class DlqController {

    public record Replayed(String eventId, String status) {}

    private final EventPipeline pipeline;
    private final DeadLetterQueue deadLetters;

    public DlqController(EventPipeline pipeline, DeadLetterQueue deadLetters) {
        this.pipeline = pipeline;
        this.deadLetters = deadLetters;
    }

    @GetMapping("/dlq")
    public List<DeadLetterView> list() {
        return deadLetters.list().stream().map(DeadLetterView::of).toList();
    }

    @PostMapping("/dlq/{id}/replay")
    public ResponseEntity<?> replay(@PathVariable String id) {
        // Read only to name the event in the response. The replay itself takes the entry atomically.
        Optional<String> eventId = deadLetters.list().stream()
                .filter(entry -> entry.id().equals(id))
                .map(entry -> entry.event().event().eventId())
                .findFirst();
        ReplayResult result = pipeline.replay(id);
        return switch (result) {
            case REPLAYED -> ResponseEntity.status(HttpStatus.ACCEPTED)
                    .body(new Replayed(eventId.orElse(null), "REPLAYED"));
            case NOT_FOUND -> ResponseEntity.status(HttpStatus.NOT_FOUND).body(ApiError.of("NOT_FOUND"));
            case FULL -> EventController.unavailable("PENDING_LIMIT_REACHED");
            case SHUTTING_DOWN -> EventController.unavailable("SHUTTING_DOWN");
        };
    }
}
