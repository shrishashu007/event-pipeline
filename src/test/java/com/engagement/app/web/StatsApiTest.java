package com.engagement.app.web;

import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.springframework.http.MediaType;

@Timeout(30)
class StatsApiTest {

    private final ApiFixture app = new ApiFixture();

    @AfterEach
    void close() {
        app.close();
    }

    @Test
    @DisplayName("R6: every number from US8 is present, with throughput for all three channels")
    void everyField() throws Exception {
        app.mvc.perform(get("/stats"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.accepted").value(0))
                .andExpect(jsonPath("$.processed").value(0))
                .andExpect(jsonPath("$.duplicates").value(0))
                .andExpect(jsonPath("$.queued").value(0))
                .andExpect(jsonPath("$.inFlight").value(0))
                .andExpect(jsonPath("$.retried").value(0))
                .andExpect(jsonPath("$.deadLettered").value(0))
                .andExpect(jsonPath("$.dlqSize").value(0))
                .andExpect(jsonPath("$.throughputPerSecond.CHAT").value(0.0))
                .andExpect(jsonPath("$.throughputPerSecond.EMAIL").value(0.0))
                .andExpect(jsonPath("$.throughputPerSecond.VOICE").value(0.0));
    }

    @Test
    @DisplayName("R8: once work has finished, queued and inFlight are 0 and the numbers reflect it")
    void afterWorkFinishes() throws Exception {
        for (String id : new String[] {"evt-1", "evt-1", "evt-2"}) {
            app.mvc.perform(post("/events").contentType(MediaType.APPLICATION_JSON)
                    .content(ApiFixture.event("acme", "cust-42", id))).andExpect(status().isAccepted());
        }
        app.mvc.perform(post("/events").contentType(MediaType.APPLICATION_JSON)
                .content(ApiFixture.event("nobody", "cust-1", "evt-3"))).andExpect(status().isAccepted());
        app.awaitIdle();

        app.mvc.perform(get("/stats"))
                .andExpect(jsonPath("$.accepted").value(4))
                .andExpect(jsonPath("$.processed").value(2))
                .andExpect(jsonPath("$.duplicates").value(1))
                .andExpect(jsonPath("$.queued").value(0))
                .andExpect(jsonPath("$.inFlight").value(0))
                .andExpect(jsonPath("$.deadLettered").value(1))
                .andExpect(jsonPath("$.dlqSize").value(1));
    }
}
