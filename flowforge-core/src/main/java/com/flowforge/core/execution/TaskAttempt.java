package com.flowforge.core.execution;

import java.time.Instant;
import java.util.UUID;

public final class TaskAttempt {

    private final UUID id;
    private final int attemptNumber;
    private final Instant createdAt;

    private TaskAttemptStatus status;
    private Instant startedAt;
    private Instant finishedAt;
    private String failureMessage;

    public TaskAttempt(int attemptNumber) {

        if (attemptNumber < 1) {
            throw new IllegalArgumentException(
                    "Attempt number must be at least 1"
            );
        }

        this.id = UUID.randomUUID();
        this.attemptNumber = attemptNumber;
        this.createdAt = Instant.now();
        this.status = TaskAttemptStatus.CREATED;
    }

    public synchronized void start() {

        requireStatus(TaskAttemptStatus.CREATED);

        this.status = TaskAttemptStatus.RUNNING;
        this.startedAt = Instant.now();
    }

    public synchronized void complete() {

        requireStatus(TaskAttemptStatus.RUNNING);

        this.status = TaskAttemptStatus.SUCCEEDED;
        this.finishedAt = Instant.now();
    }

    public synchronized void fail(String failureMessage) {

        requireStatus(TaskAttemptStatus.RUNNING);

        if (failureMessage == null || failureMessage.isBlank()) {
            throw new IllegalArgumentException(
                    "Failure message cannot be null or empty"
            );
        }

        this.status = TaskAttemptStatus.FAILED;
        this.failureMessage = failureMessage;
        this.finishedAt = Instant.now();
    }

    /**
     * Marks a running attempt as cancelled.
     */
    public synchronized void cancel() {

        requireStatus(TaskAttemptStatus.RUNNING);

        this.status = TaskAttemptStatus.CANCELLED;
        this.finishedAt = Instant.now();
    }

    /**
     * Marks a running attempt as timed out.
     */
    public synchronized void timeOut(String failureMessage) {

        requireStatus(TaskAttemptStatus.RUNNING);

        if (failureMessage == null || failureMessage.isBlank()) {
            throw new IllegalArgumentException(
                    "Timeout message cannot be null or empty"
            );
        }

        this.status = TaskAttemptStatus.TIMED_OUT;
        this.failureMessage = failureMessage;
        this.finishedAt = Instant.now();
    }

    private void requireStatus(TaskAttemptStatus expectedStatus) {

        if (this.status != expectedStatus) {
            throw new IllegalStateException(
                    "Invalid attempt state transition. Expected "
                            + expectedStatus
                            + " but found "
                            + this.status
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

    public synchronized TaskAttemptStatus getStatus() {
        return status;
    }

    public synchronized Instant getStartedAt() {
        return startedAt;
    }

    public synchronized Instant getFinishedAt() {
        return finishedAt;
    }

    public synchronized String getFailureMessage() {
        return failureMessage;
    }
}