package com.example.fanout.common;

/**
 * Envelope of a single collaborative-board update flowing through Kafka.
 *
 * <p>The producer writes this object as JSON into the {@code project-updates}
 * topic. The socket master forwards the exact same JSON to interested
 * WebSocket services, so all three services share one wire format.</p>
 *
 * @param projectId project (board) the update belongs to, in the range 1..100
 * @param eventId   globally unique event identifier (UUID)
 * @param timestamp event creation time in epoch milliseconds
 * @param content   human readable, randomly generated payload
 */
public record UpdateMessage(
        long projectId,
        String eventId,
        long timestamp,
        String content
) {
}
