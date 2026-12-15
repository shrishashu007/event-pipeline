package com.engagement.app.web;

import com.engagement.pipeline.demo.LoadGenerator;
import com.engagement.pipeline.processing.FailureSimulator;
import java.util.List;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.DeleteMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.PutMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RestController;

/**
 * Demo tools: make a customer always fail, and generate traffic.
 *
 * <p>With {@code pipeline.demo.enabled=false} this controller isn't created at all, so every {@code /demo} path
 * returns 404. They must be off in production: anyone who can reach them can make customers fail.
 */
@RestController
@ConditionalOnProperty(prefix = "pipeline.demo", name = "enabled", havingValue = "true", matchIfMissing = true)
public class DemoController {

    public record LoadRequest(Integer events, Integer customers, Integer duplicatePercent) {}

    private final FailureSimulator simulator;
    private final LoadGenerator loadGenerator;

    public DemoController(FailureSimulator simulator, LoadGenerator loadGenerator) {
        this.simulator = simulator;
        this.loadGenerator = loadGenerator;
    }

    @PutMapping("/demo/failing-customers/{tenantId}/{customerId}")
    public ResponseEntity<Void> alwaysFail(@PathVariable String tenantId, @PathVariable String customerId) {
        simulator.alwaysFail(tenantId, customerId);
        return ResponseEntity.noContent().build();
    }

    @DeleteMapping("/demo/failing-customers/{tenantId}/{customerId}")
    public ResponseEntity<Void> stopFailing(@PathVariable String tenantId, @PathVariable String customerId) {
        simulator.stopFailing(tenantId, customerId);
        return ResponseEntity.noContent().build();
    }

    @PostMapping("/demo/load")
    public ResponseEntity<?> load(@RequestBody LoadRequest request) {
        List<LoadGenerator.Problem> problems =
                LoadGenerator.check(request.events(), request.customers(), request.duplicatePercent());
        if (!problems.isEmpty()) {
            return ResponseEntity.badRequest().body(ApiError.of("INVALID_LOAD_REQUEST",
                    problems.stream().map(p -> new ApiError.Detail(p.field(), p.problem())).toList()));
        }
        return ResponseEntity.ok(
                loadGenerator.run(request.events(), request.customers(), request.duplicatePercent()));
    }
}
