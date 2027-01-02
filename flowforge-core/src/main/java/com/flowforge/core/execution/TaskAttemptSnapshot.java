
package com.flowforge.core.execution;

import java.time.Instant;
import java.util.Objects;
import java.util.UUID;

/**
 * Immutable snapshot of a single task execution attempt.
 *
 * Represents the state of an attempt at a specific point in time.
 */
public final class TaskAttemptSnapshot {

    private final UUID id;
    private final int attemptNumber;
    private final Instant createdAt;

    private final TaskAttemptStatus status;
    private final Instant startedAt;
    private final Instant finishedAt;
    private final String failureMessage;

    public TaskAttemptSnapshot(
            UUID id,
            int attemptNumber,
            Instant createdAt,
            TaskAttemptStatus status,
            Instant startedAt,
            Instant finishedAt,
            String failureMessage) {

        this.id = Objects.requireNonNull(
                id,
                "Attempt ID cannot be null"
        );

        if (attemptNumber < 1) {
            throw new IllegalArgumentException(
                    "Attempt number must be at least 1"
            );
        }

        this.attemptNumber = attemptNumber;

        this.createdAt = Objects.requireNonNull(
                createdAt,
                "Creation timestamp cannot be null"
        );

        this.status = Objects.requireNonNull(
                status,
                "Attempt status cannot be null"
        );

        this.startedAt = startedAt;
        this.finishedAt = finishedAt;
        this.failureMessage = failureMessage;
    }

    /**
     * Creates an immutable snapshot from a live TaskAttempt.
     *
     * Synchronization ensures all fields are captured
     * consistently while the attempt is not transitioning.
     */
    public static TaskAttemptSnapshot from(TaskAttempt attempt) {

        Objects.requireNonNull(
                attempt,
                "Task attempt cannot be null"
        );

        synchronized (attempt) {

            return new TaskAttemptSnapshot(
                    attempt.getId(),
                    attempt.getAttemptNumber(),
                    attempt.getCreatedAt(),
                    attempt.getStatus(),
                    attempt.getStartedAt(),
                    attempt.getFinishedAt(),
                    attempt.getFailureMessage()
            );
        }
    }

    public UUID getId() {
        return id;
    }

    public int getAttemptNumber() {
        return attemptNumber;
    }

    public Instant getCreatedAt() {
        return createdAt;
    }

    public TaskAttemptStatus getStatus() {
        return status;
    }

    public Instant getStartedAt() {
        return startedAt;
    }

    public Instant getFinishedAt() {
        return finishedAt;
    }

    public String getFailureMessage() {
        return failureMessage;
    }
}
