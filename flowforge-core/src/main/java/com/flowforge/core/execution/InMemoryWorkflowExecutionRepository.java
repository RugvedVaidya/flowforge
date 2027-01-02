
package com.flowforge.core.execution;

import com.flowforge.core.workflow.WorkflowExecutionSnapshot;

import java.util.Objects;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;

public final class InMemoryWorkflowExecutionRepository
        implements WorkflowExecutionRepository {

    private final ConcurrentMap<UUID, WorkflowExecutionSnapshot> snapshots =
            new ConcurrentHashMap<>();

    @Override
    public void save(WorkflowExecutionSnapshot snapshot) {

        Objects.requireNonNull(
                snapshot,
                "Workflow execution snapshot cannot be null"
        );

        snapshots.put(snapshot.getId(), snapshot);
    }

    @Override
    public Optional<WorkflowExecutionSnapshot> findById(
            UUID executionId) {

        Objects.requireNonNull(
                executionId,
                "Execution ID cannot be null"
        );

        return Optional.ofNullable(snapshots.get(executionId));
    }

    @Override
    public boolean existsById(UUID executionId) {

        Objects.requireNonNull(
                executionId,
                "Execution ID cannot be null"
        );

        return snapshots.containsKey(executionId);
    }

    @Override
    public void deleteById(UUID executionId) {

        Objects.requireNonNull(
                executionId,
                "Execution ID cannot be null"
        );

        snapshots.remove(executionId);
    }
}
