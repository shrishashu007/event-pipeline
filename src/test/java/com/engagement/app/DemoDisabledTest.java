package com.engagement.app;

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.test.context.SpringBootTest;

@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT, properties = "pipeline.demo.enabled=false")
class DemoDisabledTest {

    @Value("${local.server.port}")
    private int port;

    private final HttpClient http = HttpClient.newHttpClient();

    private int status(String method, String path, String body) throws Exception {
        HttpRequest request = HttpRequest.newBuilder(URI.create("http://localhost:" + port + path))
                .header("Content-Type", "application/json")
                .method(method, HttpRequest.BodyPublishers.ofString(body))
                .build();
        return http.send(request, HttpResponse.BodyHandlers.discarding()).statusCode();
    }

    @Test
    @DisplayName("R16: with demo tools off, every /demo path is 404 while the rest of the API works")
    void demoToolsAreGone() throws Exception {
        assertEquals(404, status("PUT", "/demo/failing-customers/acme/cust-1", ""));
        assertEquals(404, status("DELETE", "/demo/failing-customers/acme/cust-1", ""));
        assertEquals(404, status("POST", "/demo/load", "{\"events\": 10, \"customers\": 1, \"duplicatePercent\": 0}"));
        assertEquals(200, status("GET", "/stats", ""));
    }
}
