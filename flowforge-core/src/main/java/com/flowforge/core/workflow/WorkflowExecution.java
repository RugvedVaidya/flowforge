
package com.flowforge.core.workflow;

import com.flowforge.core.execution.RetryPolicy;
import com.flowforge.core.execution.TaskExecution;
import com.flowforge.core.execution.TaskStatus;
import com.flowforge.core.task.TaskDefinition;

import java.time.Duration;
import java.time.Instant;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;

public final class WorkflowExecution {

    private final UUID id;
    private final WorkflowDefinition workflowDefinition;
    private final Instant createdAt;

    private final Map<String, TaskExecution> taskExecutions;

    private WorkflowStatus status = WorkflowStatus.CREATED;

    public WorkflowExecution(WorkflowDefinition workflowDefinition) {
        this(workflowDefinition, Map.of());
    }

    public WorkflowExecution(
            WorkflowDefinition workflowDefinition,
            Map<String, RetryPolicy> retryPolicies) {

        this.workflowDefinition = Objects.requireNonNull(
                workflowDefinition,
                "Workflow definition cannot be null"
        );

        Objects.requireNonNull(
                retryPolicies,
                "Retry policies cannot be null"
        );

        for (String taskId : retryPolicies.keySet()) {
            if (!workflowDefinition.getTaskIds().contains(taskId)) {
                throw new IllegalArgumentException(
                        "Retry policy references unknown task: " + taskId
                );
            }

            Objects.requireNonNull(
                    retryPolicies.get(taskId),
                    "Retry policy cannot be null for task: " + taskId
            );
        }

        this.id = UUID.randomUUID();
        this.createdAt = Instant.now();
        this.taskExecutions = new LinkedHashMap<>();

        for (String taskId : workflowDefinition.getTaskIds()) {

            TaskDefinition taskDefinition =
                    workflowDefinition.getTask(taskId);

            RetryPolicy retryPolicy = retryPolicies.get(taskId);

            TaskExecution execution = retryPolicy == null
                    ? new TaskExecution(taskDefinition)
                    : new TaskExecution(taskDefinition, retryPolicy);

            taskExecutions.put(taskId, execution);
        }

        for (String taskId : workflowDefinition.getTaskIds()) {
            if (areAllDependenciesCompleted(taskId)) {
                taskExecutions.get(taskId).markReady();
            }
        }
    }

    public synchronized void startTask(String taskId) {
        getExecution(taskId).start();
        updateWorkflowStatus();
    }

    public synchronized void completeTask(String taskId) {

        getExecution(taskId).complete();

        for (String successorId :
                workflowDefinition.getSuccessors(taskId)) {

            if (areAllDependenciesCompleted(successorId)) {
                taskExecutions.get(successorId).markReady();
            }
        }

        updateWorkflowStatus();
    }

    public synchronized void failTask(
            String taskId,
            String failureMessage) {

        getExecution(taskId).fail(failureMessage);
        updateWorkflowStatus();
    }

    public synchronized void cancelTask(String taskId) {
        getExecution(taskId).cancel();
        updateWorkflowStatus();
    }

    public synchronized void skipTasks(String taskId) {
        getExecution(taskId).skip();
        updateWorkflowStatus();
    }

    public synchronized TaskStatus getTaskStatus(String taskId) {
        return getExecution(taskId).getStatus();
    }

    public synchronized Map<String, TaskStatus> getTaskStatuses() {

        Map<String, TaskStatus> statuses = new LinkedHashMap<>();

        for (Map.Entry<String, TaskExecution> entry :
                taskExecutions.entrySet()) {

            statuses.put(
                    entry.getKey(),
                    entry.getValue().getStatus()
            );
        }

        return Collections.unmodifiableMap(statuses);
    }

    public synchronized Duration getTaskRetryDelay(String taskId) {
        return getExecution(taskId).getNextRetryDelay();
    }

    public synchronized void prepareTaskRetry(String taskId) {
        getExecution(taskId).prepareForRetry();
        updateWorkflowStatus();
    }

    public synchronized WorkflowStatus getStatus() {
        return status;
    }

    public UUID getId() {
        return id;
    }

    public Instant getCreatedAt() {
        return createdAt;
    }

    public WorkflowDefinition getWorkflowDefinition() {
        return workflowDefinition;
    }

    private void updateWorkflowStatus() {

        // Terminal workflow states cannot be changed.
        if (status.isTerminal()) {
            return;
        }

        boolean allCompleted = true;
        boolean allTerminal = true;
        boolean hasFailedTask = false;
        boolean hasCancelledTask = false;
        boolean hasSkippedTask = false;
        boolean hasStartedTask = false;

        for (TaskExecution execution : taskExecutions.values()) {

            TaskStatus taskStatus = execution.getStatus();

            if (taskStatus != TaskStatus.COMPLETED) {
                allCompleted = false;
            }

            if (!taskStatus.isTerminal()) {
                allTerminal = false;
            }

            if (taskStatus == TaskStatus.FAILED) {
                hasFailedTask = true;
            }

            if (taskStatus == TaskStatus.CANCELLED) {
                hasCancelledTask = true;
            }

            if (taskStatus == TaskStatus.SKIPPED) {
                hasSkippedTask = true;
            }

            if (taskStatus != TaskStatus.PENDING
                    && taskStatus != TaskStatus.READY) {
                hasStartedTask = true;
            }
        }

        if (hasFailedTask) {
            status = WorkflowStatus.FAILED;
        } else if (hasCancelledTask) {
            status = WorkflowStatus.CANCELLED;
        } else if (allCompleted) {
            status = WorkflowStatus.COMPLETED;
        } else if (allTerminal && hasSkippedTask) {
            status = WorkflowStatus.FAILED;
        } else if (hasStartedTask) {
            status = WorkflowStatus.RUNNING;
        }
    }

    private TaskExecution getExecution(String taskId) {

        TaskExecution execution = taskExecutions.get(taskId);

        if (execution == null) {
            throw new IllegalArgumentException(
                    "Task does not exist in this workflow: " + taskId
            );
        }

        return execution;
    }

    private boolean areAllDependenciesCompleted(String taskId) {

        for (String candidateId : workflowDefinition.getTaskIds()) {

            if (workflowDefinition
                    .getSuccessors(candidateId)
                    .contains(taskId)) {

                if (taskExecutions.get(candidateId).getStatus()
                        != TaskStatus.COMPLETED) {

                    return false;
                }
            }
        }

        return true;
    }
}
