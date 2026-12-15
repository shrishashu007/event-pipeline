package com.engagement.app.config;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.engagement.pipeline.model.TenantConfig;
import com.engagement.pipeline.processing.TenantDirectory;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.ThreadPoolExecutor;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.boot.context.properties.bind.Binder;
import org.springframework.boot.context.properties.source.MapConfigurationPropertySource;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.ApplicationContext;
import org.springframework.context.SmartLifecycle;

@SpringBootTest(
        webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT,
        properties = {
                "pipeline.workers=2",
                "pipeline.max-pending=5",
                "pipeline.retry.first-wait=50ms",
                "pipeline.tenants.initech.plan=BASIC",
                "pipeline.tenants.initech.region=ap-south"
        })
class PipelineConfigurationTest {

    @Autowired
    private PipelineProperties properties;

    @Autowired
    @Qualifier("pipelineWorkers")
    private ExecutorService workers;

    @Autowired
    private TenantDirectory tenants;

    @Autowired
    private ApplicationContext context;

    @Test
    @DisplayName("R17: settings from configuration reach the pipeline; the rest keep their defaults")
    void settingsReachThePipeline() {
        assertEquals(2, ((ThreadPoolExecutor) workers).getCorePoolSize());
        assertEquals(5, properties.maxPending());
        assertEquals(Duration.ofMillis(50), properties.retry().firstWait());
        assertEquals(3, properties.retry().maxAttempts());
        assertEquals(Optional.of(new TenantConfig("BASIC", "ap-south")), tenants.find("initech"));
        assertEquals(Optional.of(new TenantConfig("PRO", "eu-west")), tenants.find("acme"));
    }

    @Test
    @DisplayName("R17: application.yml holds the defaults from the user stories")
    void defaultsInApplicationYml() {
        PipelineProperties fromCode = Binder.get(context.getEnvironment())
                .bind("pipeline", PipelineProperties.class).get();
        assertEquals(new PipelineProperties.Demo(true, "acme"), fromCode.demo());
        assertEquals(0.10, fromCode.simulatedFailureRate());
        assertEquals(Duration.ofSeconds(60), fromCode.throughputWindow());
        assertEquals(Duration.ofSeconds(30), fromCode.shutdownTimeout());
        assertEquals(new PipelineProperties.Tenant("FREE", "us-east"), fromCode.tenants().get("globex"));
    }

    @Test
    @DisplayName("R17: with nothing configured, the code's defaults match the user stories")
    void defaultsInCode() {
        PipelineProperties empty = new Binder(new MapConfigurationPropertySource(Map.of()))
                .bindOrCreate("pipeline", PipelineProperties.class);

        assertEquals(4, empty.workers());
        assertEquals(10_000, empty.maxPending());
        assertEquals(new PipelineProperties.Retry(3, Duration.ofMillis(200), 0.2), empty.retry());
        assertEquals(0.10, empty.simulatedFailureRate());
        assertEquals(Duration.ofSeconds(60), empty.throughputWindow());
        assertEquals(Duration.ofSeconds(30), empty.shutdownTimeout());
        assertEquals(new PipelineProperties.Demo(true, "acme"), empty.demo());
        assertEquals(Map.of(), empty.tenants());
    }

    @Test
    @DisplayName("R18: the pipeline stops in a higher phase than the web server, so it drains while the server answers")
    void pipelineStopsBeforeTheWebServer() {
        PipelineLifecycle pipeline = context.getBean(PipelineLifecycle.class);
        List<SmartLifecycle> webServer = context.getBeansOfType(SmartLifecycle.class).values().stream()
                .filter(bean -> bean.getClass().getName().contains("WebServer"))
                .toList();

        assertFalse(webServer.isEmpty(), "found the web server's lifecycle beans");
        for (SmartLifecycle bean : webServer) {
            assertTrue(pipeline.getPhase() > bean.getPhase(), bean.getClass().getName() + " " + bean.getPhase());
        }
    }
}
