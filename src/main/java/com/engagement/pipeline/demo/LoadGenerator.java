package com.engagement.pipeline.demo;

import com.engagement.pipeline.SubmitResult;
import com.engagement.pipeline.model.Channel;
import com.engagement.pipeline.model.EngagementEvent;
import java.time.Clock;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.atomic.AtomicLong;
import java.util.random.RandomGenerator;

/**
 * Generates traffic for a demo: unique events spread across customers, plus a share of resent copies.
 *
 * <p>Payloads are numbered per customer ({@code load-3 #1}, {@code load-3 #2}, …), so a customer's records show
 * at a glance whether they were stored in order. Each copy is sent straight after its original, so it joins the
 * same lane behind it and always counts as a duplicate.
 */
public final class LoadGenerator {

    public static final int MAX_EVENTS = 10_000;

    /** Where generated events go. In the application this is {@code EventPipeline::submit}. */
    @FunctionalInterface
    public interface Submitter {
        SubmitResult submit(EngagementEvent event);
    }

    /** One problem with a load request, naming the field. */
    public record Problem(String field, String problem) {}

    private final Submitter submitter;
    private final String tenantId;
    private final RandomGenerator random;
    private final Clock clock;
    private final AtomicLong runs = new AtomicLong();

    /**
     * @param random chooses which events are resent. Must be safe to use from several threads, such as
     *               {@link java.util.Random}
     */
    public LoadGenerator(Submitter submitter, String tenantId, RandomGenerator random, Clock clock) {
        this.submitter = Objects.requireNonNull(submitter, "submitter");
        this.tenantId = Objects.requireNonNull(tenantId, "tenantId");
        this.random = Objects.requireNonNull(random, "random");
        this.clock = Objects.requireNonNull(clock, "clock");
    }

    /** Every problem with the requested numbers, or an empty list if they can be run. */
    public static List<Problem> check(Integer events, Integer customers, Integer duplicatePercent) {
        List<Problem> problems = new ArrayList<>();
        if (events == null || events < 1 || events > MAX_EVENTS) {
            problems.add(new Problem("events", "must be between 1 and " + MAX_EVENTS));
        }
        if (customers == null || customers < 1 || (events != null && events >= 1 && customers > events)) {
            problems.add(new Problem("customers", "must be between 1 and the number of events"));
        }
        if (duplicatePercent == null || duplicatePercent < 0 || duplicatePercent > 100) {
            problems.add(new Problem("duplicatePercent", "must be between 0 and 100"));
        }
        return problems;
    }

    /** Submits the events from the calling thread and returns once all are submitted, not processed. */
    public LoadResult run(int events, int customers, int duplicatePercent) {
        List<Problem> problems = check(events, customers, duplicatePercent);
        if (!problems.isEmpty()) {
            throw new IllegalArgumentException(problems.toString());
        }
        long run = runs.incrementAndGet();
        boolean[] resend = chooseCopies(events, Math.round(events * duplicatePercent / 100.0f));
        int[] perCustomer = new int[customers];
        Channel[] channels = Channel.values();
        int accepted = 0;
        int rejected = 0;

        for (int i = 0; i < events; i++) {
            int customer = i % customers;
            String customerId = "load-" + (customer + 1);
            perCustomer[customer]++;
            EngagementEvent event = new EngagementEvent(
                    "load-" + run + "-" + (i + 1),
                    tenantId,
                    customerId,
                    channels[i % channels.length],
                    customerId + " #" + perCustomer[customer],
                    clock.instant());

            int sends = resend[i] ? 2 : 1;
            for (int s = 0; s < sends; s++) {
                if (submitter.submit(event).status() == SubmitResult.Status.ACCEPTED) {
                    accepted++;
                } else {
                    rejected++;
                }
            }
        }
        return new LoadResult(accepted, rejected);
    }

    /** Picks {@code copies} distinct events to resend: the first {@code copies} places of a partial shuffle. */
    private boolean[] chooseCopies(int events, int copies) {
        int[] order = new int[events];
        for (int i = 0; i < events; i++) {
            order[i] = i;
        }
        boolean[] chosen = new boolean[events];
        for (int i = 0; i < copies; i++) {
            int j = i + random.nextInt(events - i);
            int swap = order[i];
            order[i] = order[j];
            order[j] = swap;
            chosen[order[i]] = true;
        }
        return chosen;
    }
}
