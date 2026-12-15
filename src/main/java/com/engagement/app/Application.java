package com.engagement.app;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;

/**
 * Starts the HTTP server and the pipeline.
 *
 * <p>Spring scans only {@code com.engagement.app}. The pipeline core in {@code com.engagement.pipeline} is plain
 * Java and is created explicitly in {@link com.engagement.app.config.PipelineConfiguration}.
 */
@SpringBootApplication
public class Application {

    public static void main(String[] args) {
        SpringApplication.run(Application.class, args);
    }
}
