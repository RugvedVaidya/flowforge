
package com.flowforge.core.execution;

import com.flowforge.core.workflow.WorkflowExecutionSnapshot;

import java.util.Optional;
import java.util.UUID;

public interface WorkflowExecutionRepository {

    /**
     * Saves a point-in-time snapshot of a workflow execution.
     * An existing snapshot with the same execution ID is replaced.
     */
    void save(WorkflowExecutionSnapshot snapshot);

    /**
     * Finds the latest saved snapshot for an execution.
     */
    Optional<WorkflowExecutionSnapshot> findById(UUID executionId);

    /**
     * Checks whether a snapshot exists for the execution ID.
     */
    boolean existsById(UUID executionId);

    /**
     * Deletes the saved snapshot for the execution ID.
     */
    void deleteById(UUID executionId);
}
