
package com.flowforge.core.workflow;

import com.flowforge.core.execution.RetryPolicy;
import com.flowforge.core.execution.TaskExecution;
import com.flowforge.core.execution.TaskResult;
import com.flowforge.core.execution.TaskStatus;

import java.time.Duration;
import java.time.Instant;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;

public final class WorkflowExecution {

    private final UUID id;
    private final WorkflowDefinition workflowDefinition;
    private final Instant createdAt;

    private final Map<String, TaskExecution> taskExecutions;

    private WorkflowStatus status;

    private boolean workflowCancellationRequested;
    private boolean managedExecution;

    public WorkflowExecution(
            WorkflowDefinition workflowDefinition) {

        this(workflowDefinition, Collections.emptyMap());
    }

    public WorkflowExecution(
            WorkflowDefinition workflowDefinition,
            Map<String, RetryPolicy> retryPolicies) {

        this.id = UUID.randomUUID();

        this.workflowDefinition = Objects.requireNonNull(
                workflowDefinition,
                "Workflow definition cannot be null"
        );

        Objects.requireNonNull(
                retryPolicies,
                "Retry policies cannot be null"
        );

        this.createdAt = Instant.now();
        this.taskExecutions = new LinkedHashMap<>();

        this.status = WorkflowStatus.CREATED;
        this.workflowCancellationRequested = false;
        this.managedExecution = false;

        validateRetryPolicies(retryPolicies);

        for (String taskId : workflowDefinition.getTaskIds()) {

            RetryPolicy retryPolicy = retryPolicies.getOrDefault(
                    taskId,
                    new RetryPolicy(
                            1,
                            Duration.ZERO,
                            Duration.ZERO,
                            1L
                    )
            );

            TaskExecution taskExecution = new TaskExecution(
                    workflowDefinition.getTask(taskId),
                    retryPolicy
            );

            taskExecutions.put(taskId, taskExecution);
        }

        for (String taskId : workflowDefinition.getTaskIds()) {

            if (workflowDefinition.getPredecessors(taskId).isEmpty()) {
                taskExecutions.get(taskId).markReady();
            }
        }
    }

    private void validateRetryPolicies(
            Map<String, RetryPolicy> retryPolicies) {

        for (Map.Entry<String, RetryPolicy> entry :
                retryPolicies.entrySet()) {

            String taskId = entry.getKey();

            if (taskId == null
                    || !workflowDefinition.getTaskIds().contains(taskId)) {

                throw new IllegalArgumentException(
                        "Retry policy references an unknown task: "
                                + taskId
                );
            }

            Objects.requireNonNull(
                    entry.getValue(),
                    "Retry policy cannot be null for task: " + taskId
            );
        }
    }

    public synchronized void startTask(String taskId) {

        ensureWorkflowAcceptsExecution();

        TaskExecution execution = getExecution(taskId);

        if (!areAllDependenciesCompleted(taskId)) {

            throw new IllegalStateException(
                    "Cannot start task before all dependencies complete: "
                            + taskId
            );
        }

        execution.start();

        updateWorkflowStatus();
    }

    public synchronized void completeTask(String taskId) {

        TaskExecution execution = getExecution(taskId);

        execution.complete();

        unlockSuccessors(taskId);

        updateWorkflowStatus();
    }

    public synchronized void completeTask(
            String taskId,
            TaskResult result,
            UUID expectedAttemptId) {

        TaskExecution execution = getExecution(taskId);

        execution.complete(result, expectedAttemptId);

        unlockSuccessors(taskId);

        updateWorkflowStatus();
    }

    private void unlockSuccessors(String taskId) {

        for (String successorId :
                workflowDefinition.getSuccessors(taskId)) {

            if (areAllDependenciesCompleted(successorId)) {

                TaskExecution successor = getExecution(successorId);

                if (successor.getStatus() == TaskStatus.PENDING) {
                    successor.markReady();
                }
            }
        }
    }

    public synchronized Map<String, TaskResult> getPredecessorResults(
            String taskId) {

        validateTaskId(taskId);

        if (!areAllDependenciesCompleted(taskId)) {

            throw new IllegalStateException(
                    "Cannot retrieve predecessor results before "
                            + "all dependencies complete: " + taskId
            );
        }

        Map<String, TaskResult> results = new LinkedHashMap<>();

        for (String predecessorId :
                workflowDefinition.getPredecessors(taskId)) {

            TaskExecution predecessor = getExecution(predecessorId);

            Optional<TaskResult> result = predecessor.getResult();

            result.ifPresent(
                    taskResult -> results.put(predecessorId, taskResult)
            );
        }

        return Collections.unmodifiableMap(results);
    }

    public synchronized TaskResult getPredecessorResult(
            String taskId,
            String predecessorId) {

        validatePredecessor(taskId, predecessorId);

        Map<String, TaskResult> results =
                getPredecessorResults(taskId);

        TaskResult result = results.get(predecessorId);

        if (result == null) {

            throw new IllegalStateException(
                    "Predecessor has not published a result: "
                            + predecessorId
            );
        }

        return result;
    }

    public synchronized Object getPredecessorOutput(
            String taskId,
            String predecessorId,
            String outputName) {

        Objects.requireNonNull(
                outputName,
                "Output name cannot be null"
        );

        return getPredecessorResult(
                taskId,
                predecessorId
        ).getOutput(outputName);
    }

    private void validatePredecessor(
            String taskId,
            String predecessorId) {

        validateTaskId(taskId);

        Objects.requireNonNull(
                predecessorId,
                "Predecessor task ID cannot be null"
        );

        if (!workflowDefinition.getPredecessors(taskId)
                .contains(predecessorId)) {

            throw new IllegalArgumentException(
                    predecessorId
                            + " is not a predecessor of "
                            + taskId
            );
        }
    }

    private void validateTaskId(String taskId) {

        if (taskId == null
                || !workflowDefinition.getTaskIds().contains(taskId)) {

            throw new IllegalArgumentException(
                    "Unknown task ID: " + taskId
            );
        }
    }

    public synchronized void failTask(
            String taskId,
            String failureMessage) {

        TaskExecution execution = getExecution(taskId);

        execution.fail(failureMessage);

        updateWorkflowStatus();
    }

    public synchronized boolean timeoutTask(
            String taskId,
            String timeoutMessage) {

        TaskExecution execution = getExecution(taskId);

        boolean timedOut = execution.timeOut(timeoutMessage);

        if (timedOut) {
            updateWorkflowStatus();
        }

        return timedOut;
    }

    public synchronized void cancelTask(String taskId) {

        TaskExecution execution = getExecution(taskId);

        if (execution.getStatus() == TaskStatus.RUNNING) {
            execution.requestCancellation();
        } else {
            execution.cancel();
        }

        updateWorkflowStatus();
    }

    public synchronized void cancelWorkflow() {

        if (status.isTerminal()) {
            return;
        }

        workflowCancellationRequested = true;
        status = WorkflowStatus.CANCELLING;

        for (TaskExecution execution : taskExecutions.values()) {

            TaskStatus taskStatus = execution.getStatus();

            if (taskStatus == TaskStatus.PENDING
                    || taskStatus == TaskStatus.READY
                    || taskStatus == TaskStatus.RETRY_WAITING) {

                execution.cancel();

            } else if (taskStatus == TaskStatus.RUNNING) {

                if (!execution.isCancellationRequested()) {
                    execution.requestCancellation();
                }
            }
        }

        updateWorkflowStatus();
    }

    public synchronized boolean isTaskCancellationRequested(
            String taskId) {

        return getExecution(taskId).isCancellationRequested();
    }

    public synchronized void markTaskCancelled(String taskId) {

        TaskExecution execution = getExecution(taskId);

        if (!workflowCancellationRequested
                && !execution.isCancellationRequested()) {

            throw new IllegalStateException(
                    "Task cancellation has not been requested: "
                            + taskId
            );
        }

        execution.markCancelled();

        updateWorkflowStatus();
    }

    public synchronized void skipTasks(String... taskIds) {

        Objects.requireNonNull(
                taskIds,
                "Task IDs cannot be null"
        );

        for (String taskId : taskIds) {
            getExecution(taskId).skip();
        }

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

        ensureWorkflowAcceptsExecution();

        TaskExecution execution = getExecution(taskId);

        execution.prepareForRetry();

        updateWorkflowStatus();
    }

    public synchronized WorkflowStatus getStatus() {
        return status;
    }

    public UUID getId() {
        return id;
    }

    public WorkflowDefinition getWorkflowDefinition() {
        return workflowDefinition;
    }

    public Instant getCreatedAt() {
        return createdAt;
    }

    public synchronized TaskExecution getExecution(String taskId) {

        TaskExecution execution = taskExecutions.get(taskId);

        if (execution == null) {

            throw new IllegalArgumentException(
                    "Unknown task ID: " + taskId
            );
        }

        return execution;
    }

    public synchronized boolean areAllDependenciesCompleted(
            String taskId) {

        validateTaskId(taskId);

        for (String predecessorId :
                workflowDefinition.getPredecessors(taskId)) {

            if (getExecution(predecessorId).getStatus()
                    != TaskStatus.COMPLETED) {

                return false;
            }
        }

        return true;
    }

    public synchronized void beginExecution() {

        if (status != WorkflowStatus.CREATED || managedExecution) {

            throw new IllegalStateException(
                    "Workflow execution has already started"
            );
        }

        managedExecution = true;
    }

    private void ensureWorkflowAcceptsExecution() {

        if (workflowCancellationRequested
                || status.isTerminal()
                || status == WorkflowStatus.CANCELLING) {

            throw new IllegalStateException(
                    "Workflow does not accept new task executions"
            );
        }
    }

    private void updateWorkflowStatus() {

        boolean hasFailedTask = false;
        boolean hasCancelledTask = false;
        boolean hasStartedTask = false;

        boolean allCompleted = true;
        boolean allTerminal = true;

        for (TaskExecution execution : taskExecutions.values()) {

            TaskStatus taskStatus = execution.getStatus();

            if (taskStatus == TaskStatus.FAILED
                    || taskStatus == TaskStatus.TIMED_OUT) {

                hasFailedTask = true;
            }

            if (taskStatus == TaskStatus.CANCELLED) {
                hasCancelledTask = true;
            }

            if (taskStatus == TaskStatus.RUNNING
                    || taskStatus == TaskStatus.RETRY_WAITING
                    || taskStatus == TaskStatus.COMPLETED
                    || taskStatus == TaskStatus.FAILED
                    || taskStatus == TaskStatus.TIMED_OUT) {

                hasStartedTask = true;
            }

            if (taskStatus != TaskStatus.COMPLETED) {
                allCompleted = false;
            }

            if (!taskStatus.isTerminal()) {
                allTerminal = false;
            }
        }

        if (workflowCancellationRequested) {

            status = allTerminal
                    ? WorkflowStatus.CANCELLED
                    : WorkflowStatus.CANCELLING;

            return;
        }

        if (hasFailedTask) {

            if (!managedExecution || allTerminal) {
                status = WorkflowStatus.FAILED;
            } else {
                status = WorkflowStatus.RUNNING;
            }

        } else if (hasCancelledTask) {

            status = WorkflowStatus.CANCELLED;

        } else if (allCompleted) {

            status = WorkflowStatus.COMPLETED;

        } else if (allTerminal) {

            status = WorkflowStatus.FAILED;

        } else if (hasStartedTask) {

            status = WorkflowStatus.RUNNING;
        }
    }

    public synchronized boolean timeoutTask(
            String taskId,
            UUID expectedAttemptId,
            String timeoutMessage) {

        TaskExecution execution = getExecution(taskId);

        boolean timedOut = execution.timeOut(
                expectedAttemptId,
                timeoutMessage
        );

        if (timedOut) {
            updateWorkflowStatus();
        }

        return timedOut;
    }

    public synchronized boolean isWorkflowCancellationRequested() {
        return workflowCancellationRequested;
    }

    public synchronized boolean isManagedExecution() {
        return managedExecution;
    }
}
