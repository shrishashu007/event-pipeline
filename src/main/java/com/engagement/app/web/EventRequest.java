package com.engagement.app.web;

/**
 * The body of {@code POST /events}, read as plain strings. Converting {@code channel} and {@code timestamp} here
 * would stop at the first bad value; {@link EventRequestCheck} checks them all and reports every problem at once.
 */
public record EventRequest(
        String eventId,
        String tenantId,
        String customerId,
        String channel,
        String payload,
        String timestamp) {}
