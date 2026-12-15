package com.engagement.app.web;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import java.time.Duration;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.springframework.http.MediaType;
import org.springframework.test.web.servlet.ResultActions;

@Timeout(30)
class EventApiTest {

    private ApiFixture app = new ApiFixture();

    @AfterEach
    void close() {
        app.close();
    }

    private ResultActions send(String json) throws Exception {
        return app.mvc.perform(post("/events").contentType(MediaType.APPLICATION_JSON).content(json));
    }

    @Test
    @DisplayName("R1: a valid event gets 202 with its ID, and is stored afterwards")
    void acceptsValidEvent() throws Exception {
        send(ApiFixture.event("acme", "cust-42", "evt-1001"))
                .andExpect(status().isAccepted())
                .andExpect(jsonPath("$.eventId").value("evt-1001"))
                .andExpect(jsonPath("$.status").value("ACCEPTED"));

        app.awaitIdle();
        assertEquals(1, app.store.findByCustomer("acme", "cust-42").size());
    }

    @Test
    @DisplayName("R2: one 400 names every invalid field, and nothing is queued")
    void rejectsInvalidEvent() throws Exception {
        send("""
                {"eventId": " ", "tenantId": "acme", "customerId": "cust-42", "channel": "FAX",
                 "payload": "hi", "timestamp": "yesterday"}
                """)
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.error").value("INVALID_EVENT"))
                .andExpect(jsonPath("$.details.length()").value(3))
                .andExpect(jsonPath("$.details[0].field").value("eventId"))
                .andExpect(jsonPath("$.details[1].field").value("channel"))
                .andExpect(jsonPath("$.details[1].problem").value("must be CHAT, EMAIL or VOICE"))
                .andExpect(jsonPath("$.details[2].field").value("timestamp"));

        assertEquals(0, app.pipeline.stats().accepted());
    }

    @Test
    @DisplayName("R2: a body that isn't JSON gets 400 MALFORMED_JSON")
    void rejectsBrokenJson() throws Exception {
        send("{\"eventId\": ").andExpect(status().isBadRequest()).andExpect(jsonPath("$.error").value("MALFORMED_JSON"));
        send("").andExpect(status().isBadRequest()).andExpect(jsonPath("$.error").value("MALFORMED_JSON"));
    }

    @Test
    @DisplayName("R3: at the pending limit 503 PENDING_LIMIT_REACHED; once work finishes, 202 again")
    void pendingLimit() throws Exception {
        app.close();
        CountDownLatch started = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        app = new ApiFixture(1, processor -> (event, attempt) -> {
            started.countDown();
            release.await(10, TimeUnit.SECONDS);
            return processor.process(event, attempt);
        });

        send(ApiFixture.event("acme", "cust-1", "evt-1")).andExpect(status().isAccepted());
        assertTrue(started.await(5, TimeUnit.SECONDS));
        send(ApiFixture.event("acme", "cust-2", "evt-2"))
                .andExpect(status().isServiceUnavailable())
                .andExpect(jsonPath("$.error").value("PENDING_LIMIT_REACHED"));

        release.countDown();
        app.awaitIdle();
        send(ApiFixture.event("acme", "cust-2", "evt-2")).andExpect(status().isAccepted());
    }

    @Test
    @DisplayName("R3: while shutting down, 503 SHUTTING_DOWN")
    void shuttingDown() throws Exception {
        app.pipeline.shutdown(Duration.ofSeconds(1));

        send(ApiFixture.event("acme", "cust-1", "evt-1"))
                .andExpect(status().isServiceUnavailable())
                .andExpect(jsonPath("$.error").value("SHUTTING_DOWN"));
    }
}
