package com.engagement.app.web;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.delete;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.put;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import java.util.List;
import java.util.stream.IntStream;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.springframework.http.MediaType;

@Timeout(30)
class DemoApiTest {

    private static final String SWITCH = "/demo/failing-customers/acme/cust-bad";

    private final ApiFixture app = new ApiFixture();

    @AfterEach
    void close() {
        app.close();
    }

    private void send(String eventId) throws Exception {
        app.mvc.perform(post("/events").contentType(MediaType.APPLICATION_JSON)
                .content(ApiFixture.event("acme", "cust-bad", eventId))).andExpect(status().isAccepted());
    }

    private void load(String body, int expectedStatus) throws Exception {
        app.mvc.perform(post("/demo/load").contentType(MediaType.APPLICATION_JSON).content(body))
                .andExpect(status().is(expectedStatus));
    }

    @Test
    @DisplayName("R13: PUT and DELETE always give 204; events fail only while the customer is switched on")
    void failureSwitch() throws Exception {
        app.mvc.perform(put(SWITCH)).andExpect(status().isNoContent());
        app.mvc.perform(put(SWITCH)).andExpect(status().isNoContent());
        send("evt-1");
        app.awaitIdle();
        app.mvc.perform(get("/dlq"))
                .andExpect(jsonPath("$.length()").value(1))
                .andExpect(jsonPath("$[0].attempts").value(3))
                .andExpect(jsonPath("$[0].failureType").value("TEMPORARY"));

        app.mvc.perform(delete(SWITCH)).andExpect(status().isNoContent());
        app.mvc.perform(delete(SWITCH)).andExpect(status().isNoContent());
        send("evt-2");
        app.awaitIdle();
        assertEquals(1, app.store.findByCustomer("acme", "cust-bad").size());
    }

    @Test
    @DisplayName("R14: load submits events plus duplicates, and each customer's payloads are stored in order")
    void generatesLoad() throws Exception {
        app.mvc.perform(post("/demo/load").contentType(MediaType.APPLICATION_JSON)
                        .content("{\"events\": 100, \"customers\": 10, \"duplicatePercent\": 10}"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.accepted").value(110))
                .andExpect(jsonPath("$.rejected").value(0));
        app.awaitIdle();

        List<String> payloads = app.store.findByCustomer("acme", "load-3").stream()
                .map(r -> r.event().payload()).toList();
        assertEquals(IntStream.rangeClosed(1, 10).mapToObj(i -> "load-3 #" + i).toList(), payloads);
        app.mvc.perform(get("/stats"))
                .andExpect(jsonPath("$.processed").value(100))
                .andExpect(jsonPath("$.duplicates").value(10));
    }

    @Test
    @DisplayName("R15: numbers outside the limits are each named; a missing body is MALFORMED_JSON")
    void rejectsBadLoadRequests() throws Exception {
        app.mvc.perform(post("/demo/load").contentType(MediaType.APPLICATION_JSON)
                        .content("{\"events\": 0, \"customers\": 0, \"duplicatePercent\": 101}"))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.error").value("INVALID_LOAD_REQUEST"))
                .andExpect(jsonPath("$.details[0].field").value("events"))
                .andExpect(jsonPath("$.details[1].field").value("customers"))
                .andExpect(jsonPath("$.details[2].field").value("duplicatePercent"));
        app.mvc.perform(post("/demo/load").contentType(MediaType.APPLICATION_JSON)
                        .content("{\"events\": 10001, \"customers\": 5, \"duplicatePercent\": 5}"))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.details.length()").value(1))
                .andExpect(jsonPath("$.details[0].problem").value("must be between 1 and 10000"));
        load("{}", 400);
        app.mvc.perform(post("/demo/load").contentType(MediaType.APPLICATION_JSON).content(""))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.error").value("MALFORMED_JSON"));
        assertEquals(0, app.pipeline.stats().accepted());
    }
}
