
package com.flowforge.core.workflow;

import com.flowforge.core.execution.TaskExecution;
import com.flowforge.core.execution.TaskExecutionSnapshot;

import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;

public final class WorkflowExecutionSnapshot {

    private final UUID id;

    private final String workflowDefinitionId;
    private final String workflowName;
    private final int workflowVersion;

    private final WorkflowStatus status;
    private final Instant createdAt;
    private final boolean cancellationRequested;

    private final Map<String, TaskExecutionSnapshot> taskExecutions;

    private WorkflowExecutionSnapshot(
            UUID id,
            String workflowDefinitionId,
            String workflowName,
            int workflowVersion,
            WorkflowStatus status,
            Instant createdAt,
            boolean cancellationRequested,
            Map<String, TaskExecutionSnapshot> taskExecutions) {

        this.id = Objects.requireNonNull(id, "Execution ID cannot be null");
        this.workflowDefinitionId = Objects.requireNonNull(
                workflowDefinitionId,
                "Workflow definition ID cannot be null"
        );
        this.workflowName = Objects.requireNonNull(
                workflowName,
                "Workflow name cannot be null"
        );

        if (workflowVersion < 1) {
            throw new IllegalArgumentException(
                    "Workflow version must be at least 1"
            );
        }

        this.workflowVersion = workflowVersion;

        this.status = Objects.requireNonNull(
                status,
                "Workflow status cannot be null"
        );

        this.createdAt = Objects.requireNonNull(
                createdAt,
                "Creation time cannot be null"
        );

        this.cancellationRequested = cancellationRequested;

        Objects.requireNonNull(
                taskExecutions,
                "Task executions cannot be null"
        );

        Map<String, TaskExecutionSnapshot> copy = new LinkedHashMap<>();

        for (Map.Entry<String, TaskExecutionSnapshot> entry :
                taskExecutions.entrySet()) {

            String taskId = Objects.requireNonNull(
                    entry.getKey(),
                    "Task ID cannot be null"
            );

            TaskExecutionSnapshot snapshot = Objects.requireNonNull(
                    entry.getValue(),
                    "Task snapshot cannot be null"
            );

            if (!taskId.equals(snapshot.getTaskId())) {
                throw new IllegalArgumentException(
                        "Task map key must match snapshot task ID"
                );
            }

            copy.put(taskId, snapshot);
        }

        this.taskExecutions = Collections.unmodifiableMap(copy);
    }

    public static WorkflowExecutionSnapshot from(
            WorkflowExecution execution) {

        Objects.requireNonNull(
                execution,
                "Workflow execution cannot be null"
        );

        synchronized (execution) {

            WorkflowDefinition definition =
                    execution.getWorkflowDefinition();

            Map<String, TaskExecutionSnapshot> taskSnapshots =
                    new LinkedHashMap<>();

            for (String taskId : definition.getTaskIds()) {

                TaskExecution taskExecution =
                        execution.getExecution(taskId);

                TaskExecutionSnapshot taskSnapshot =
                        TaskExecutionSnapshot.from(taskExecution);

                taskSnapshots.put(taskId, taskSnapshot);
            }

            return new WorkflowExecutionSnapshot(
                    execution.getId(),
                    definition.getId(),
                    definition.getName(),
                    definition.getVersion(),
                    execution.getStatus(),
                    execution.getCreatedAt(),
                    execution.isWorkflowCancellationRequested(),
                    taskSnapshots
            );
        }
    }

    public UUID getId() {
        return id;
    }

    public String getWorkflowDefinitionId() {
        return workflowDefinitionId;
    }

    public String getWorkflowName() {
        return workflowName;
    }

    public int getWorkflowVersion() {
        return workflowVersion;
    }

    public WorkflowStatus getStatus() {
        return status;
    }

    public Instant getCreatedAt() {
        return createdAt;
    }

    public boolean isCancellationRequested() {
        return cancellationRequested;
    }

    public Map<String, TaskExecutionSnapshot> getTaskExecutions() {
        return taskExecutions;
    }

    public Optional<TaskExecutionSnapshot> getTaskExecution(
            String taskId) {

        Objects.requireNonNull(taskId, "Task ID cannot be null");

        return Optional.ofNullable(taskExecutions.get(taskId));
    }

    public List<TaskExecutionSnapshot> getTaskExecutionList() {
        return Collections.unmodifiableList(
                new ArrayList<>(taskExecutions.values())
        );
    }

    public int getTaskCount() {
        return taskExecutions.size();
    }
}
