package com.engagement.app.web;

import com.engagement.pipeline.EventPipeline;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RestController;

/** {@code GET /stats}. Reading never pauses the pipeline, so numbers may disagree briefly while events move. */
@RestController
public class StatsController {

    private final EventPipeline pipeline;

    public StatsController(EventPipeline pipeline) {
        this.pipeline = pipeline;
    }

    @GetMapping("/stats")
    public StatsView stats() {
        return StatsView.of(pipeline.stats());
    }
}
