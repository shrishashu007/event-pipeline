package com.engagement.app.config;

import com.engagement.pipeline.EventPipeline;
import com.engagement.pipeline.ShutdownReport;
import java.time.Duration;
import java.util.Objects;
import java.util.concurrent.ExecutorService;
import org.apache.commons.logging.Log;
import org.apache.commons.logging.LogFactory;
import org.springframework.context.SmartLifecycle;

/**
 * Drains the pipeline when the application stops, then stops its thread pools.
 *
 * <p>Spring stops lifecycle beans from the highest phase to the lowest. This bean uses the highest phase, and the
 * web server's own shutdown runs in a lower one, so the server is still answering while the pipeline drains: a
 * request that arrives meanwhile gets {@code 503 SHUTTING_DOWN} rather than a refused connection.
 */
public final class PipelineLifecycle implements SmartLifecycle {

    // Spring's own logging API, which goes straight to Logback. java.util.logging would lose these lines: its
    // shutdown hook resets its handlers while this one is still draining.
    private static final Log LOG = LogFactory.getLog(PipelineLifecycle.class);

    private final EventPipeline pipeline;
    private final ExecutorService workers;
    private final ExecutorService timer;
    private final Duration timeout;
    private volatile boolean running;

    public PipelineLifecycle(EventPipeline pipeline, ExecutorService workers, ExecutorService timer, Duration timeout) {
        this.pipeline = Objects.requireNonNull(pipeline, "pipeline");
        this.workers = Objects.requireNonNull(workers, "workers");
        this.timer = Objects.requireNonNull(timer, "timer");
        this.timeout = Objects.requireNonNull(timeout, "timeout");
    }

    @Override
    public void start() {
        running = true;
    }

    @Override
    public void stop() {
        try {
            LOG.info("Stopping the pipeline: waiting up to " + timeout + " for pending events");
            ShutdownReport report = pipeline.shutdown(timeout);
            LOG.info("Pipeline stopped: completed=" + report.completed()
                    + ", unfinished=" + report.unfinished().size()
                    + ", DLQ entries lost=" + report.deadLetters().size());
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        } finally {
            // The timer first, so no retry hands a lane to a pool that is going away.
            timer.shutdownNow();
            workers.shutdownNow();
            running = false;
        }
    }

    @Override
    public boolean isRunning() {
        return running;
    }

    @Override
    public int getPhase() {
        return SmartLifecycle.DEFAULT_PHASE; // the highest phase, so this stops before the web server
    }
}
