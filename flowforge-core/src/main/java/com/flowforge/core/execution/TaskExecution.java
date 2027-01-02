
package com.flowforge.core.execution;

import com.flowforge.core.task.TaskDefinition;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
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

    /*
     * Published only after a successful attempt.
     */
    private TaskResult result;

    public TaskExecution(
            TaskDefinition taskDefinition,
            RetryPolicy retryPolicy) {

        this.id = UUID.randomUUID();

        this.taskDefinition = Objects.requireNonNull(
                taskDefinition,
                "Task definition cannot be null"
        );

        this.retryPolicy = Objects.requireNonNull(
                retryPolicy,
                "Retry policy cannot be null"
        );

        this.createdAt = Instant.now();
        this.attempts = new ArrayList<>();
        this.status = TaskStatus.PENDING;
        this.cancellationRequested = false;
        this.result = null;
    }

    public TaskExecution(TaskDefinition taskDefinition) {
        this(
                taskDefinition,
                new RetryPolicy(
                        1,
                        Duration.ZERO,
                        Duration.ZERO,
                        1L
                )
        );
    }

    public synchronized void markReady() {
        requireStatus(TaskStatus.PENDING);
        this.status = TaskStatus.READY;
    }

    public synchronized void start() {

        requireStatus(TaskStatus.READY);

        if (cancellationRequested) {
            throw new IllegalStateException(
                    "Cannot start a task with cancellation requested"
            );
        }

        TaskAttempt attempt = new TaskAttempt(
                attempts.size() + 1
        );

        attempt.start();
        attempts.add(attempt);

        if (startedAt == null) {
            startedAt = Instant.now();
        }

        status = TaskStatus.RUNNING;
    }

    /**
     * Completes a task without publishing a result.
     *
     * Retained for backward compatibility with existing
     * TaskExecution and WorkflowExecution callers.
     */
    public synchronized void complete() {

        requireStatus(TaskStatus.RUNNING);

        if (cancellationRequested) {
            throw new IllegalStateException(
                    "Cannot complete a task with cancellation requested"
            );
        }

        completeCurrentAttempt();
    }

    /**
     * Completes a task and atomically publishes its result.
     *
     * The expected attempt ID prevents an outdated worker
     * from publishing results after a newer attempt has started.
     */
    public synchronized void complete(
            TaskResult result,
            UUID expectedAttemptId) {

        Objects.requireNonNull(
                result,
                "Task result cannot be null"
        );

        Objects.requireNonNull(
                expectedAttemptId,
                "Expected attempt ID cannot be null"
        );

        requireStatus(TaskStatus.RUNNING);

        if (cancellationRequested) {
            throw new IllegalStateException(
                    "Cannot complete a task with cancellation requested"
            );
        }

        if (!id.equals(result.getTaskExecutionId())) {
            throw new IllegalArgumentException(
                    "Task result belongs to a different task execution"
            );
        }

        if (!getCurrentAttemptId().equals(expectedAttemptId)) {
            throw new IllegalStateException(
                    "Cannot publish a result from a stale attempt"
            );
        }

        this.result = result;

        completeCurrentAttempt();
    }

    private void completeCurrentAttempt() {

        getCurrentAttempt().complete();

        status = TaskStatus.COMPLETED;
        finishedAt = Instant.now();
    }

    /**
     * Returns the successful task result, if one has been published.
     */
    public synchronized Optional<TaskResult> getResult() {
        return Optional.ofNullable(result);
    }

    public synchronized void fail(String failureMessage) {

        requireStatus(TaskStatus.RUNNING);

        if (cancellationRequested) {
            throw new IllegalStateException(
                    "Cannot fail a task with cancellation requested"
            );
        }

        if (failureMessage == null || failureMessage.isBlank()) {
            throw new IllegalArgumentException(
                    "Failure message cannot be null or empty"
            );
        }

        getCurrentAttempt().fail(failureMessage);

        this.failureMessage = failureMessage;

        if (retryPolicy.canRetry(attempts.size())) {
            status = TaskStatus.RETRY_WAITING;
        } else {
            status = TaskStatus.FAILED;
            finishedAt = Instant.now();
        }
    }

    /**
     * Marks the current running attempt as timed out.
     */
    public synchronized boolean timeOut(String timeoutMessage) {

        if (status != TaskStatus.RUNNING || cancellationRequested) {
            return false;
        }

        return timeOut(getCurrentAttemptId(), timeoutMessage);
    }

    /**
     * Attempt-aware timeout handling.
     */
    public synchronized boolean timeOut(
            UUID expectedAttemptId,
            String timeoutMessage) {

        if (status != TaskStatus.RUNNING || cancellationRequested) {
            return false;
        }

        if (expectedAttemptId == null
                || !getCurrentAttemptId().equals(expectedAttemptId)) {
            return false;
        }

        if (timeoutMessage == null || timeoutMessage.isBlank()) {
            throw new IllegalArgumentException(
                    "Timeout message cannot be null or empty"
            );
        }

        getCurrentAttempt().timeOut(timeoutMessage);

        if (retryPolicy.canRetry(attempts.size())) {
            status = TaskStatus.RETRY_WAITING;
        } else {
            status = TaskStatus.TIMED_OUT;
            finishedAt = Instant.now();
            failureMessage = timeoutMessage;
        }

        return true;
    }

    public synchronized void prepareForRetry() {

        requireStatus(TaskStatus.RETRY_WAITING);

        if (cancellationRequested) {
            throw new IllegalStateException(
                    "Cannot retry a task with cancellation requested"
            );
        }

        status = TaskStatus.READY;
    }

    public synchronized Duration getNextRetryDelay() {

        if (status != TaskStatus.RETRY_WAITING) {
            throw new IllegalStateException(
                    "Task is not waiting for retry"
            );
        }

        return retryPolicy.getDelayBeforeNextAttempt(
                attempts.size()
        );
    }

    public synchronized void cancel() {

        if (status != TaskStatus.PENDING
                && status != TaskStatus.READY
                && status != TaskStatus.RETRY_WAITING) {

            throw new IllegalStateException(
                    "Only pending, ready or retry-waiting tasks "
                            + "can be cancelled directly"
            );
        }

        status = TaskStatus.CANCELLED;
        finishedAt = Instant.now();
    }

    public synchronized void requestCancellation() {

        requireStatus(TaskStatus.RUNNING);

        if (cancellationRequested) {
            throw new IllegalStateException(
                    "Cancellation has already been requested"
            );
        }

        cancellationRequested = true;
    }

    public synchronized boolean isCancellationRequested() {
        return cancellationRequested;
    }

    public synchronized void markCancelled() {

        requireStatus(TaskStatus.RUNNING);

        if (!cancellationRequested) {
            throw new IllegalStateException(
                    "Cancellation has not been requested"
            );
        }

        getCurrentAttempt().cancel();

        status = TaskStatus.CANCELLED;
        finishedAt = Instant.now();
    }

    public synchronized void skip() {

        requireStatus(TaskStatus.PENDING);

        status = TaskStatus.SKIPPED;
        finishedAt = Instant.now();
    }

    private TaskAttempt getCurrentAttempt() {

        if (attempts.isEmpty()) {
            throw new IllegalStateException(
                    "Task has no execution attempts"
            );
        }

        return attempts.get(attempts.size() - 1);
    }

    private void requireStatus(TaskStatus expectedStatus) {

        if (status != expectedStatus) {
            throw new IllegalStateException(
                    "Invalid task state transition. Expected "
                            + expectedStatus
                            + " but found "
                            + status
            );
        }
    }

    public UUID getId() {
        return id;
    }

    public TaskDefinition getTaskDefinition() {
        return taskDefinition;
    }

    public RetryPolicy getRetryPolicy() {
        return retryPolicy;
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

    public synchronized int getAttemptCount() {
        return attempts.size();
    }

    public synchronized String getFailureMessage() {
        return failureMessage;
    }

    public synchronized List<TaskAttempt> getAttempts() {

        return Collections.unmodifiableList(
                new ArrayList<>(attempts)
        );
    }

    public synchronized UUID getCurrentAttemptId() {

        if (attempts.isEmpty()) {
            throw new IllegalStateException(
                    "Task has no execution attempts"
            );
        }

        return attempts.get(attempts.size() - 1).getId();
    }
}
