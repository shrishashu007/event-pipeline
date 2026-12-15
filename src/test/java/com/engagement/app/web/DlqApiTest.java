package com.engagement.app.web;

import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import com.engagement.pipeline.dlq.FailureType;
import com.engagement.pipeline.model.AcceptedEvent;
import com.engagement.pipeline.model.Channel;
import com.engagement.pipeline.model.EngagementEvent;
import java.time.Duration;
import java.time.Instant;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.springframework.http.MediaType;

@Timeout(30)
class DlqApiTest {

    private ApiFixture app = new ApiFixture();

    @AfterEach
    void close() {
        app.close();
    }

    private void send(String json) throws Exception {
        app.mvc.perform(post("/events").contentType(MediaType.APPLICATION_JSON).content(json))
                .andExpect(status().isAccepted());
    }

    private String addEntry(String eventId) {
        return app.deadLetters.add(new AcceptedEvent(new EngagementEvent(eventId, "acme", "cust-9", Channel.EMAIL,
                "hi", Instant.EPOCH), 5), "failed earlier", FailureType.TEMPORARY, 3, ApiFixture.NOW).id();
    }

    @Test
    @DisplayName("R4: an empty DLQ is an empty list")
    void emptyList() throws Exception {
        app.mvc.perform(get("/dlq")).andExpect(status().isOk()).andExpect(jsonPath("$.length()").value(0));
    }

    @Test
    @DisplayName("R4: entries have every field from US6 and are listed oldest first")
    void listsEntries() throws Exception {
        send(ApiFixture.event("nobody", "cust-1", "evt-1"));
        app.awaitIdle();
        send(ApiFixture.event("nobody", "cust-2", "evt-2"));
        app.awaitIdle();

        app.mvc.perform(get("/dlq"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.length()").value(2))
                .andExpect(jsonPath("$[0].id").value("dlq-1"))
                .andExpect(jsonPath("$[0].event.eventId").value("evt-1"))
                .andExpect(jsonPath("$[0].event.tenantId").value("nobody"))
                .andExpect(jsonPath("$[0].event.channel").value("CHAT"))
                .andExpect(jsonPath("$[0].event.timestamp").value("2026-12-14T10:15:30Z"))
                .andExpect(jsonPath("$[0].sequence").value(1))
                .andExpect(jsonPath("$[0].reason").value("Unknown tenant: nobody"))
                .andExpect(jsonPath("$[0].failureType").value("PERMANENT"))
                .andExpect(jsonPath("$[0].attempts").value(1))
                .andExpect(jsonPath("$[0].failedAt").value("2026-12-14T10:15:31Z"))
                .andExpect(jsonPath("$[1].event.eventId").value("evt-2"));
    }

    @Test
    @DisplayName("R5: replay gets 202, then 404 for the same id; an unknown id gets 404")
    void replay() throws Exception {
        String id = addEntry("evt-old");

        app.mvc.perform(post("/dlq/" + id + "/replay"))
                .andExpect(status().isAccepted())
                .andExpect(jsonPath("$.eventId").value("evt-old"))
                .andExpect(jsonPath("$.status").value("REPLAYED"));
        app.mvc.perform(post("/dlq/" + id + "/replay"))
                .andExpect(status().isNotFound())
                .andExpect(jsonPath("$.error").value("NOT_FOUND"));
        app.mvc.perform(post("/dlq/dlq-999/replay")).andExpect(status().isNotFound());

        app.awaitIdle();
        assertTrue(app.store.findByCustomer("acme", "cust-9").size() == 1);
    }

    @Test
    @DisplayName("R5: replay gets 503 when the pipeline is full, and the entry stays")
    void replayWhenFull() throws Exception {
        app.close();
        CountDownLatch started = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        app = new ApiFixture(1, processor -> (event, attempt) -> {
            started.countDown();
            release.await(10, TimeUnit.SECONDS);
            return processor.process(event, attempt);
        });
        String id = addEntry("evt-old");
        send(ApiFixture.event("acme", "cust-1", "evt-busy"));
        assertTrue(started.await(5, TimeUnit.SECONDS));

        app.mvc.perform(post("/dlq/" + id + "/replay"))
                .andExpect(status().isServiceUnavailable())
                .andExpect(jsonPath("$.error").value("PENDING_LIMIT_REACHED"));
        app.mvc.perform(get("/dlq")).andExpect(jsonPath("$[0].id").value(id));
        release.countDown();
    }

    @Test
    @DisplayName("R5: replay gets 503 SHUTTING_DOWN while shutting down")
    void replayWhileShuttingDown() throws Exception {
        String id = addEntry("evt-old");
        app.pipeline.shutdown(Duration.ofSeconds(1));

        app.mvc.perform(post("/dlq/" + id + "/replay"))
                .andExpect(status().isServiceUnavailable())
                .andExpect(jsonPath("$.error").value("SHUTTING_DOWN"));
    }
}
