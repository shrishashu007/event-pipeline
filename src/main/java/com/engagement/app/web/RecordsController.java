package com.engagement.app.web;

import com.engagement.pipeline.store.EventStore;
import java.util.ArrayList;
import java.util.List;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

/** {@code GET /records?tenantId=&customerId=}: one customer's records in the order they were stored. */
@RestController
public class RecordsController {

    private final EventStore store;

    public RecordsController(EventStore store) {
        this.store = store;
    }

    @GetMapping("/records")
    public ResponseEntity<?> records(
            @RequestParam(required = false) String tenantId, @RequestParam(required = false) String customerId) {
        // Checked by hand rather than with required = true, so one response can name both missing parameters.
        List<ApiError.Detail> missing = new ArrayList<>();
        if (tenantId == null || tenantId.isBlank()) {
            missing.add(new ApiError.Detail("tenantId", "must be given"));
        }
        if (customerId == null || customerId.isBlank()) {
            missing.add(new ApiError.Detail("customerId", "must be given"));
        }
        if (!missing.isEmpty()) {
            return ResponseEntity.badRequest().body(ApiError.of("INVALID_REQUEST", missing));
        }
        return ResponseEntity.ok(store.findByCustomer(tenantId, customerId).stream().map(RecordView::of).toList());
    }
}
