
package com.flowforge.core.execution;

import com.flowforge.core.task.TaskDefinition;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Objects;
import java.util.UUID;

public final class TaskExecution {

    private final UUID id;
    private final TaskDefinition taskDefinition;
    private final RetryPolicy retryPolicy;
    private final Instant createdAt;
    private final List<TaskAttempt> attempts;

    private TaskStatus status;
    private Instant startedAt;
    private Instant finishedAt;
    private String failureMessage;
    private boolean cancellationRequested;

    public TaskExecution(TaskDefinition taskDefinition) {
        this(
                taskDefinition,
                new RetryPolicy(
                        1,
                        Duration.ZERO,
                        Duration.ZERO,
                        1
                )
        );
    }

    public TaskExecution(
            TaskDefinition taskDefinition,
            RetryPolicy retryPolicy
    ) {
        this.taskDefinition = Objects.requireNonNull(
                taskDefinition,
                "Task definition cannot be null"
        );

        this.retryPolicy = Objects.requireNonNull(
                retryPolicy,
                "Retry policy cannot be null"
        );

        this.id = UUID.randomUUID();
        this.createdAt = Instant.now();
        this.status = TaskStatus.PENDING;
        this.attempts = new ArrayList<>();
        this.cancellationRequested = false;
    }

    public synchronized void markReady() {
        requireStatus(TaskStatus.PENDING);
        this.status = TaskStatus.READY;
    }

    public synchronized void start() {
        requireStatus(TaskStatus.READY);

        TaskAttempt attempt = new TaskAttempt(attempts.size() + 1);
        attempt.start();

        attempts.add(attempt);

        this.status = TaskStatus.RUNNING;

        if (startedAt == null) {
            startedAt = Instant.now();
        }
    }

    public synchronized void complete() {
        requireStatus(TaskStatus.RUNNING);

        if (cancellationRequested) {
            throw new IllegalStateException(
                    "Cannot complete a task after cancellation was requested"
            );
        }

        getCurrentAttempt().complete();

        this.status = TaskStatus.COMPLETED;
        this.finishedAt = Instant.now();
        this.failureMessage = null;
    }

    public synchronized void fail(String failureMessage) {
        requireStatus(TaskStatus.RUNNING);

        if (cancellationRequested) {
            throw new IllegalStateException(
                    "Cannot fail a task after cancellation was requested"
            );
        }

        if (failureMessage == null || failureMessage.isBlank()) {
            throw new IllegalArgumentException(
                    "Failure message cannot be null or empty"
            );
        }

        getCurrentAttempt().fail(failureMessage);

        this.failureMessage = failureMessage;

        int currentAttempt = attempts.size();

        if (retryPolicy.canRetry(currentAttempt)) {
            this.status = TaskStatus.RETRY_WAITING;
        } else {
            this.status = TaskStatus.FAILED;
            this.finishedAt = Instant.now();
        }
    }

    public synchronized void prepareForRetry() {
        requireStatus(TaskStatus.RETRY_WAITING);
        this.status = TaskStatus.READY;
    }

    public synchronized Duration getNextRetryDelay() {
        requireStatus(TaskStatus.RETRY_WAITING);

        return retryPolicy.getDelayBeforeNextAttempt(
                attempts.size()
        );
    }

    /**
     * Immediately cancels a task that is not currently executing.
     */
    public synchronized void cancel() {

        if (status != TaskStatus.PENDING
                && status != TaskStatus.READY
                && status != TaskStatus.RETRY_WAITING) {

            throw new IllegalStateException(
                    "Only pending, ready or retry-waiting tasks "
                            + "can be cancelled immediately"
            );
        }

        this.status = TaskStatus.CANCELLED;
        this.finishedAt = Instant.now();
    }

    /**
     * Requests cancellation of a currently running task.
     * The task remains RUNNING until its execution actually stops.
     */
    public synchronized void requestCancellation() {
        requireStatus(TaskStatus.RUNNING);

        if (cancellationRequested) {
            throw new IllegalStateException(
                    "Cancellation has already been requested"
            );
        }

        this.cancellationRequested = true;
    }

    public synchronized boolean isCancellationRequested() {
        return cancellationRequested;
    }

    /**
     * Marks a running task as cancelled after its execution has stopped.
     */
    public synchronized void markCancelled() {
        requireStatus(TaskStatus.RUNNING);

        if (!cancellationRequested) {
            throw new IllegalStateException(
                    "Cancellation must be requested before marking "
                            + "a running task as cancelled"
            );
        }

        getCurrentAttempt().cancel();

        this.status = TaskStatus.CANCELLED;
        this.finishedAt = Instant.now();
    }

    public synchronized void skip() {
        requireStatus(TaskStatus.PENDING);

        this.status = TaskStatus.SKIPPED;
        this.finishedAt = Instant.now();
    }

    private TaskAttempt getCurrentAttempt() {
        if (attempts.isEmpty()) {
            throw new IllegalStateException(
                    "No task attempt exists"
            );
        }

        return attempts.get(attempts.size() - 1);
    }

    private void requireStatus(TaskStatus expectedStatus) {
        if (this.status != expectedStatus) {
            throw new IllegalStateException(
                    "Invalid task state transition. Expected "
                            + expectedStatus
                            + " but found "
                            + this.status
            );
        }
    }

    public UUID getId() {
        return id;
    }

    public TaskDefinition getTaskDefinition() {
        return taskDefinition;
    }

    public Instant getCreatedAt() {
        return createdAt;
    }

    public synchronized TaskStatus getStatus() {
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

    public synchronized int getAttemptCount() {
        return attempts.size();
    }

    public synchronized List<TaskAttempt> getAttempts() {
        return Collections.unmodifiableList(
                new ArrayList<>(attempts)
        );
    }

    public RetryPolicy getRetryPolicy() {
        return retryPolicy;
    }
}
