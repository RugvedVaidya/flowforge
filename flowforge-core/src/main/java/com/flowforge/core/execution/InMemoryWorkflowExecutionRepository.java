
package com.flowforge.core.execution;

import com.flowforge.core.workflow.WorkflowExecution;

import java.util.Objects;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;

/**
 * Thread-safe in-memory implementation of WorkflowExecutionRepository.
 *
 * Executions are stored using their unique execution IDs.
 * Data is lost when the application shuts down.
 */
public final class InMemoryWorkflowExecutionRepository
        implements WorkflowExecutionRepository {

    private final ConcurrentMap<UUID, WorkflowExecution> executions =
            new ConcurrentHashMap<>();

    @Override
    public void save(WorkflowExecution execution) {
        Objects.requireNonNull(execution, "Workflow execution cannot be null");

        executions.put(execution.getId(), execution);
    }

    @Override
    public Optional<WorkflowExecution> findById(UUID executionId) {
        Objects.requireNonNull(executionId, "Execution ID cannot be null");

        return Optional.ofNullable(executions.get(executionId));
    }

    @Override
    public boolean existsById(UUID executionId) {
        Objects.requireNonNull(executionId, "Execution ID cannot be null");

        return executions.containsKey(executionId);
    }

    @Override
    public void deleteById(UUID executionId) {
        Objects.requireNonNull(executionId, "Execution ID cannot be null");

        executions.remove(executionId);
    }
}
