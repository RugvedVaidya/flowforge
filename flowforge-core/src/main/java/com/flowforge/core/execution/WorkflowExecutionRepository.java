
package com.flowforge.core.execution;

import com.flowforge.core.workflow.WorkflowExecution;

import java.util.Optional;
import java.util.UUID;

/**
 * Defines the persistence contract for workflow executions.
 *
 * Implementations may store executions in memory, a relational
 * database, or another durable storage system.
 */
public interface WorkflowExecutionRepository {

    /**
     * Saves a workflow execution.
     *
     * If an execution with the same ID already exists,
     * its stored representation should be updated.
     */
    void save(WorkflowExecution execution);

    /**
     * Retrieves a workflow execution by its unique ID.
     */
    Optional<WorkflowExecution> findById(UUID executionId);

    /**
     * Checks whether an execution exists.
     */
    boolean existsById(UUID executionId);

    /**
     * Deletes an execution by its unique ID.
     */
    void deleteById(UUID executionId);
}
