
package com.flowforge.core.execution;

import com.flowforge.core.dag.DAG;
import com.flowforge.core.dag.DAGNode;
import com.flowforge.core.task.TaskDefinition;
import com.flowforge.core.workflow.WorkflowDefinition;
import com.flowforge.core.workflow.WorkflowExecution;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.LinkedHashMap;
import java.util.Map;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.*;

class InMemoryWorkflowExecutionRepositoryTest {

    private WorkflowExecutionRepository repository;

    @BeforeEach
    void setUp() {
        repository = new InMemoryWorkflowExecutionRepository();
    }

    @Test
    void shouldSaveAndRetrieveWorkflowExecution() {
        WorkflowExecution execution = createExecution();

        repository.save(execution);

        var result = repository.findById(execution.getId());

        assertTrue(result.isPresent());
        assertSame(execution, result.get());
    }

    @Test
    void shouldReturnEmptyWhenExecutionDoesNotExist() {
        UUID unknownId = UUID.randomUUID();

        var result = repository.findById(unknownId);

        assertTrue(result.isEmpty());
    }

    @Test
    void shouldReturnTrueWhenExecutionExists() {
        WorkflowExecution execution = createExecution();

        repository.save(execution);

        assertTrue(repository.existsById(execution.getId()));
    }

    @Test
    void shouldReturnFalseWhenExecutionDoesNotExist() {
        assertFalse(repository.existsById(UUID.randomUUID()));
    }

    @Test
    void shouldDeleteWorkflowExecution() {
        WorkflowExecution execution = createExecution();

        repository.save(execution);
        repository.deleteById(execution.getId());

        assertFalse(repository.existsById(execution.getId()));
        assertTrue(repository.findById(execution.getId()).isEmpty());
    }

    @Test
    void shouldAllowDeletingNonExistentExecution() {
        assertDoesNotThrow(
                () -> repository.deleteById(UUID.randomUUID())
        );
    }

    @Test
    void shouldRejectNullWorkflowExecution() {
        assertThrows(
                NullPointerException.class,
                () -> repository.save(null)
        );
    }

    @Test
    void shouldRejectNullExecutionId() {
        assertAll(
                () -> assertThrows(
                        NullPointerException.class,
                        () -> repository.findById(null)
                ),
                () -> assertThrows(
                        NullPointerException.class,
                        () -> repository.existsById(null)
                ),
                () -> assertThrows(
                        NullPointerException.class,
                        () -> repository.deleteById(null)
                )
        );
    }

    private WorkflowExecution createExecution() {
        return new WorkflowExecution(createWorkflow());
    }

    private WorkflowDefinition createWorkflow() {
        Map<String, TaskDefinition> tasks = new LinkedHashMap<>();

        tasks.put("A", new TaskDefinition("A", "Task A"));
        tasks.put("B", new TaskDefinition("B", "Task B"));

        DAG dag = new DAG();
        dag.addNode(new DAGNode("A"));
        dag.addNode(new DAGNode("B"));
        dag.addEdge("A", "B");

        return new WorkflowDefinition(
                "workflow-1",
                "Test Workflow",
                1,
                tasks,
                dag
        );
    }
}
