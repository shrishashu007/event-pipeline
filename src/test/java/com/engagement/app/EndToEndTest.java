package com.engagement.app;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.function.Predicate;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.test.context.SpringBootTest;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

/**
 * The reviewer's path from US11, Example 1, against the real server on a random port: make a customer fail, see
 * the event in the DLQ, fix the customer, replay, and read the records in the order they ran.
 */
@SpringBootTest(
        webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT,
        properties = {"pipeline.simulated-failure-rate=0", "pipeline.retry.first-wait=10ms"})
class EndToEndTest {

    @Value("${local.server.port}")
    private int port;

    private final HttpClient http = HttpClient.newHttpClient();
    private final JsonMapper json = JsonMapper.builder().build();

    private record Reply(int status, JsonNode body) {}

    private Reply call(String method, String path, String body) throws Exception {
        HttpRequest request = HttpRequest.newBuilder(URI.create("http://localhost:" + port + path))
                .header("Content-Type", "application/json")
                .method(method, body == null
                        ? HttpRequest.BodyPublishers.noBody()
                        : HttpRequest.BodyPublishers.ofString(body))
                .build();
        HttpResponse<String> response = http.send(request, HttpResponse.BodyHandlers.ofString());
        String text = response.body();
        return new Reply(response.statusCode(), text == null || text.isBlank() ? null : json.readTree(text));
    }

    private static String event(String eventId) {
        return """
                {"eventId": "%s", "tenantId": "acme", "customerId": "cust-e2e", "channel": "CHAT",
                 "payload": "message %s", "timestamp": "2026-12-14T10:15:30Z"}
                """.formatted(eventId, eventId);
    }

    /** Asks repeatedly, with a time limit, until the answer passes the check. */
    private JsonNode waitFor(String path, Predicate<JsonNode> check) throws Exception {
        long deadline = System.nanoTime() + Duration.ofSeconds(10).toNanos();
        JsonNode body = call("GET", path, null).body();
        while (!check.test(body)) {
            assertTrue(System.nanoTime() < deadline, "timed out waiting on " + path + ": " + body);
            Thread.sleep(10);
            body = call("GET", path, null).body();
        }
        return body;
    }

    private static List<String> ids(JsonNode records) {
        List<String> ids = new ArrayList<>();
        records.forEach(r -> ids.add(r.get("eventId").asString()));
        return ids;
    }

    @Test
    @Timeout(60)
    @DisplayName("R1, R4, R5, R11, R13, R19: fail, inspect, fix, replay and read the records, over real HTTP")
    void reviewerPath() throws Exception {
        String records = "/records?tenantId=acme&customerId=cust-e2e";
        assertEquals(204, call("PUT", "/demo/failing-customers/acme/cust-e2e", null).status());

        Reply accepted = call("POST", "/events", event("A1"));
        assertEquals(202, accepted.status());
        assertEquals("ACCEPTED", accepted.body().get("status").asString());
        JsonNode dlq = waitFor("/dlq", body -> body.size() == 1);
        assertEquals("A1", dlq.get(0).get("event").get("eventId").asString());
        assertEquals(3, dlq.get(0).get("attempts").asInt());

        assertEquals(204, call("DELETE", "/demo/failing-customers/acme/cust-e2e", null).status());
        assertEquals(202, call("POST", "/events", event("A2")).status());
        assertEquals(202, call("POST", "/events", event("A3")).status());
        waitFor(records, body -> body.size() == 2);

        Reply replayed = call("POST", "/dlq/" + dlq.get(0).get("id").asString() + "/replay", null);
        assertEquals(202, replayed.status());
        assertEquals("A1", replayed.body().get("eventId").asString());
        JsonNode stored = waitFor(records, body -> body.size() == 3);

        assertEquals(List.of("A2", "A3", "A1"), ids(stored));
        assertTrue(stored.get(2).get("sequence").asLong() < stored.get(0).get("sequence").asLong(),
                "the replayed event keeps its original, lower sequence number");
        assertEquals(0, waitFor("/dlq", body -> body.size() == 0).size());

        JsonNode stats = call("GET", "/stats", null).body();
        assertEquals(3, stats.get("accepted").asLong());
        assertEquals(3, stats.get("processed").asLong());
        assertEquals(1, stats.get("deadLettered").asLong());
        assertEquals(0, stats.get("dlqSize").asLong());
        assertEquals(2, stats.get("retried").asLong());
        assertEquals(0, stats.get("queued").asLong() + stats.get("inFlight").asLong());
    }

    @Test
    @DisplayName("R2: over real HTTP, an invalid event gets 400 naming the field")
    void invalidEventOverHttp() throws Exception {
        Reply reply = call("POST", "/events", event("B1").replace("CHAT", "FAX"));

        assertEquals(400, reply.status());
        assertEquals("INVALID_EVENT", reply.body().get("error").asString());
        assertEquals("channel", reply.body().get("details").get(0).get("field").asString());
    }
}
