
package com.flowforge.core.execution;

import com.flowforge.core.dag.DAG;
import com.flowforge.core.dag.DAGNode;
import com.flowforge.core.task.TaskDefinition;
import com.flowforge.core.workflow.WorkflowDefinition;
import com.flowforge.core.workflow.WorkflowExecution;
import com.flowforge.core.workflow.WorkflowExecutionSnapshot;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.LinkedHashMap;
import java.util.Map;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.*;

class InMemoryWorkflowExecutionRepositoryTest {

    private InMemoryWorkflowExecutionRepository repository;

    @BeforeEach
    void setUp() {
        repository = new InMemoryWorkflowExecutionRepository();
    }

    private WorkflowExecution createExecution() {

        Map<String, TaskDefinition> tasks = new LinkedHashMap<>();

        tasks.put("A", new TaskDefinition("A", "Task A"));
        tasks.put("B", new TaskDefinition("B", "Task B"));

        DAG dag = new DAG();

        dag.addNode(new DAGNode("A"));
        dag.addNode(new DAGNode("B"));

        dag.addEdge("A", "B");

        WorkflowDefinition definition = new WorkflowDefinition(
                "workflow-1",
                "Repository Test Workflow",
                1,
                tasks,
                dag
        );

        return new WorkflowExecution(definition);
    }

    @Test
    void shouldSaveAndRetrieveWorkflowExecution() {

        WorkflowExecution execution = createExecution();

        WorkflowExecutionSnapshot snapshot =
                WorkflowExecutionSnapshot.from(execution);

        repository.save(snapshot);

        WorkflowExecutionSnapshot savedSnapshot =
                repository.findById(execution.getId()).orElseThrow();

        assertEquals(snapshot.getId(), savedSnapshot.getId());
        assertEquals(
                snapshot.getWorkflowDefinitionId(),
                savedSnapshot.getWorkflowDefinitionId()
        );
        assertEquals(
                snapshot.getStatus(),
                savedSnapshot.getStatus()
        );
        assertEquals(
                snapshot.getTaskCount(),
                savedSnapshot.getTaskCount()
        );
    }

    @Test
    void shouldReturnEmptyWhenExecutionDoesNotExist() {

        UUID unknownId = UUID.randomUUID();

        assertTrue(repository.findById(unknownId).isEmpty());
    }

    @Test
    void shouldCheckWhetherExecutionExists() {

        WorkflowExecution execution = createExecution();

        WorkflowExecutionSnapshot snapshot =
                WorkflowExecutionSnapshot.from(execution);

        assertFalse(repository.existsById(execution.getId()));

        repository.save(snapshot);

        assertTrue(repository.existsById(execution.getId()));
    }

    @Test
    void shouldDeleteWorkflowExecution() {

        WorkflowExecution execution = createExecution();

        WorkflowExecutionSnapshot snapshot =
                WorkflowExecutionSnapshot.from(execution);

        repository.save(snapshot);

        assertTrue(repository.existsById(execution.getId()));

        repository.deleteById(execution.getId());

        assertFalse(repository.existsById(execution.getId()));
        assertTrue(repository.findById(execution.getId()).isEmpty());
    }

    @Test
    void shouldReplaceExistingSnapshotWhenSavedAgain() {

        WorkflowExecution execution = createExecution();

        WorkflowExecutionSnapshot firstSnapshot =
                WorkflowExecutionSnapshot.from(execution);

        repository.save(firstSnapshot);

        execution.startTask("A");

        WorkflowExecutionSnapshot secondSnapshot =
                WorkflowExecutionSnapshot.from(execution);

        repository.save(secondSnapshot);

        WorkflowExecutionSnapshot savedSnapshot =
                repository.findById(execution.getId()).orElseThrow();

        assertEquals(
                TaskStatus.READY,
                firstSnapshot.getTaskExecution("A")
                        .orElseThrow()
                        .getStatus()
        );

        assertEquals(
                TaskStatus.RUNNING,
                savedSnapshot.getTaskExecution("A")
                        .orElseThrow()
                        .getStatus()
        );

        assertEquals(
                secondSnapshot.getId(),
                savedSnapshot.getId()
        );
    }

    @Test
    void shouldKeepPreviouslySavedSnapshotUnchanged() {

        WorkflowExecution execution = createExecution();

        WorkflowExecutionSnapshot firstSnapshot =
                WorkflowExecutionSnapshot.from(execution);

        repository.save(firstSnapshot);

        execution.startTask("A");

        WorkflowExecutionSnapshot secondSnapshot =
                WorkflowExecutionSnapshot.from(execution);

        repository.save(secondSnapshot);

        // The original snapshot represents the earlier point in time.
        assertEquals(
                TaskStatus.READY,
                firstSnapshot.getTaskExecution("A")
                        .orElseThrow()
                        .getStatus()
        );

        // The repository now contains the newer snapshot.
        assertEquals(
                TaskStatus.RUNNING,
                repository.findById(execution.getId())
                        .orElseThrow()
                        .getTaskExecution("A")
                        .orElseThrow()
                        .getStatus()
        );
    }

    @Test
    void shouldRejectNullSnapshot() {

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
}
