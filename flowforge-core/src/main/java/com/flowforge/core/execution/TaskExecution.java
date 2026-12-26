package com.flowforge.core.execution;

import com.flowforge.core.task.TaskDefinition;

import java.time.Instant;
import java.util.Objects;
import java.util.UUID;

public final class TaskExecution {
    
    private final UUID id;
    private final TaskDefinition taskDefinition;
    private final Instant createdAt;

    private TaskStatus status;
    private Instant startedAt;
    private Instant finishedAt;
    private String failureMessage;

    public TaskExecution(TaskDefinition taskDefinition) {

        this.taskDefinition = Objects.requireNonNull(taskDefinition, "Task Definition cannot be null");

        this.id = UUID.randomUUID();
        this.createdAt = Instant.now();
        this.status = TaskStatus.PENDING;
    }

    public synchronized void markReady() {

        requireStatus(TaskStatus.PENDING);

        this.status = TaskStatus.READY;
    }

    public synchronized void start() {
        
        requireStatus(TaskStatus.READY);

        this.status = TaskStatus.RUNNING;
        this.startedAt = Instant.now();
    }

    public synchronized void complete() {

        requireStatus(TaskStatus.RUNNING);

        this.status = TaskStatus.COMPLETED;
        this.finishedAt = Instant.now();
    }

    public synchronized void fail(String failureMessage) {

        requireStatus(TaskStatus.RUNNING);

        if(failureMessage == null || failureMessage.isBlank()) {
            throw new IllegalArgumentException("Failure message cannot be null or empty");
        }

        this.status = TaskStatus.FAILED;
        this.failureMessage = failureMessage;
        this.finishedAt = Instant.now();
    }

     public synchronized void cancel() {

        if (status != TaskStatus.PENDING && status != TaskStatus.READY) {
            throw new IllegalStateException("Only pending or ready tasks can be cancelled");
        }

        this.status = TaskStatus.CANCELLED;
        this.finishedAt = Instant.now();
    }

    private void requireStatus(TaskStatus expectedStatus) {

        if (this.status != expectedStatus) {
            throw new IllegalStateException("Invalid task state transition. Expected " + expectedStatus + " but found " + this.status);
        }
    }

    public UUID getId() {
        return id;
    }

    public TaskDefinition getTaskDefinition() {
        return taskDefinition;
    }

    public synchronized TaskStatus getStatus() {
        return status;
    }

    public Instant getCreatedAt() {
        return createdAt;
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

    public synchronized void skip() {
        requireStatus(TaskStatus.PENDING);
        this.status = TaskStatus.SKIPPED;
        this.finishedAt = Instant.now();
    }
}
 