
package com.flowforge.core.execution;

import com.flowforge.core.task.TaskDefinition;

import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;

/**
 * Immutable snapshot of a task execution.
 *
 * Captures the task's state, timing information,
 * retry history, failure details and published result.
 */
public final class TaskExecutionSnapshot {

    private final UUID id;
    private final String taskId;
    private final String taskName;

    private final TaskStatus status;

    private final Instant createdAt;
    private final Instant startedAt;
    private final Instant finishedAt;

    private final String failureMessage;
    private final boolean cancellationRequested;

    private final List<TaskAttemptSnapshot> attempts;
    private final TaskResult result;

    public TaskExecutionSnapshot(
            UUID id,
            String taskId,
            String taskName,
            TaskStatus status,
            Instant createdAt,
            Instant startedAt,
            Instant finishedAt,
            String failureMessage,
            boolean cancellationRequested,
            List<TaskAttemptSnapshot> attempts,
            TaskResult result) {

        this.id = Objects.requireNonNull(
                id,
                "Task execution ID cannot be null"
        );

        if (taskId == null || taskId.isBlank()) {
            throw new IllegalArgumentException(
                    "Task ID cannot be null or empty"
            );
        }

        if (taskName == null || taskName.isBlank()) {
            throw new IllegalArgumentException(
                    "Task name cannot be null or empty"
            );
        }

        this.taskId = taskId;
        this.taskName = taskName;

        this.status = Objects.requireNonNull(
                status,
                "Task status cannot be null"
        );

        this.createdAt = Objects.requireNonNull(
                createdAt,
                "Creation timestamp cannot be null"
        );

        this.startedAt = startedAt;
        this.finishedAt = finishedAt;
        this.failureMessage = failureMessage;
        this.cancellationRequested = cancellationRequested;

        Objects.requireNonNull(
                attempts,
                "Attempt snapshots cannot be null"
        );

        List<TaskAttemptSnapshot> attemptCopy =
                new ArrayList<>(attempts);

        if (attemptCopy.stream().anyMatch(Objects::isNull)) {
            throw new IllegalArgumentException(
                    "Attempt snapshots cannot contain null values"
            );
        }

        this.attempts = Collections.unmodifiableList(attemptCopy);

        this.result = result;
    }

    /**
     * Creates a snapshot from a live TaskExecution.
     */
    public static TaskExecutionSnapshot from(TaskExecution execution) {

        Objects.requireNonNull(
                execution,
                "Task execution cannot be null"
        );

        synchronized (execution) {

            List<TaskAttemptSnapshot> attemptSnapshots =
                    execution.getAttempts()
                            .stream()
                            .map(TaskAttemptSnapshot::from)
                            .toList();

            TaskDefinition definition =
                    execution.getTaskDefinition();

            return new TaskExecutionSnapshot(
                    execution.getId(),
                    definition.getId(),
                    definition.getName(),
                    execution.getStatus(),
                    execution.getCreatedAt(),
                    execution.getStartedAt(),
                    execution.getFinishedAt(),
                    execution.getFailureMessage(),
                    execution.isCancellationRequested(),
                    attemptSnapshots,
                    execution.getResult().orElse(null)
            );
        }
    }

    public UUID getId() {
        return id;
    }

    public String getTaskId() {
        return taskId;
    }

    public String getTaskName() {
        return taskName;
    }

    public TaskStatus getStatus() {
        return status;
    }

    public Instant getCreatedAt() {
        return createdAt;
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

    public boolean isCancellationRequested() {
        return cancellationRequested;
    }

    public List<TaskAttemptSnapshot> getAttempts() {
        return attempts;
    }

    public int getAttemptCount() {
        return attempts.size();
    }

    public Optional<TaskResult> getResult() {
        return Optional.ofNullable(result);
    }
}
