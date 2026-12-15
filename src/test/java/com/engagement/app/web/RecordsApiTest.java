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
class RecordsApiTest {

    private final ApiFixture app = new ApiFixture();

    @AfterEach
    void close() {
        app.close();
    }

    private void send(String tenantId, String customerId, String eventId) throws Exception {
        app.mvc.perform(post("/events").contentType(MediaType.APPLICATION_JSON)
                .content(ApiFixture.event(tenantId, customerId, eventId))).andExpect(status().isAccepted());
    }

    @Test
    @DisplayName("R11: one tenant's customer's records, in stored order, with the fields from US10")
    void listsRecords() throws Exception {
        send("acme", "cust-42", "evt-1");
        send("acme", "cust-42", "evt-2");
        send("globex", "cust-42", "evt-3");
        app.awaitIdle();

        app.mvc.perform(get("/records").param("tenantId", "acme").param("customerId", "cust-42"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.length()").value(2))
                .andExpect(jsonPath("$[0].eventId").value("evt-1"))
                .andExpect(jsonPath("$[1].eventId").value("evt-2"))
                .andExpect(jsonPath("$[0].sequence").value(1))
                .andExpect(jsonPath("$[1].sequence").value(2))
                .andExpect(jsonPath("$[0].processedNumber").isNumber())
                .andExpect(jsonPath("$[0].tenantId").value("acme"))
                .andExpect(jsonPath("$[0].channel").value("CHAT"))
                .andExpect(jsonPath("$[0].payload").value("Where is my order?"))
                .andExpect(jsonPath("$[0].timestamp").value("2026-12-14T10:15:30Z"))
                .andExpect(jsonPath("$[0].attempts").value(1))
                .andExpect(jsonPath("$[0].tenantConfig.plan").value("PRO"))
                .andExpect(jsonPath("$[0].tenantConfig.region").value("eu-west"));
        app.mvc.perform(get("/records").param("tenantId", "globex").param("customerId", "cust-42"))
                .andExpect(jsonPath("$.length()").value(1))
                .andExpect(jsonPath("$[0].eventId").value("evt-3"));
    }

    @Test
    @DisplayName("R11: a customer with no records gets an empty list")
    void emptyList() throws Exception {
        app.mvc.perform(get("/records").param("tenantId", "acme").param("customerId", "nobody"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.length()").value(0));
    }

    @Test
    @DisplayName("R12: each missing parameter is named")
    void namesMissingParameters() throws Exception {
        app.mvc.perform(get("/records").param("tenantId", "acme"))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.error").value("INVALID_REQUEST"))
                .andExpect(jsonPath("$.details.length()").value(1))
                .andExpect(jsonPath("$.details[0].field").value("customerId"));
        app.mvc.perform(get("/records"))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.details[0].field").value("tenantId"))
                .andExpect(jsonPath("$.details[1].field").value("customerId"));
    }
}
