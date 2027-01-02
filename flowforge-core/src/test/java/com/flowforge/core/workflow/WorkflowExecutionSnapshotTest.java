
package com.flowforge.core.workflow;

import com.flowforge.core.dag.DAG;
import com.flowforge.core.dag.DAGNode;
import com.flowforge.core.execution.TaskExecutionSnapshot;
import com.flowforge.core.execution.TaskStatus;
import com.flowforge.core.task.TaskDefinition;

import org.junit.jupiter.api.Test;

import java.util.LinkedHashMap;
import java.util.Map;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.*;

class WorkflowExecutionSnapshotTest {

    private WorkflowDefinition createWorkflow() {

        Map<String, TaskDefinition> tasks = new LinkedHashMap<>();

        tasks.put("A", new TaskDefinition("A", "Task A"));
        tasks.put("B", new TaskDefinition("B", "Task B"));
        tasks.put("C", new TaskDefinition("C", "Task C"));

        DAG dag = new DAG();

        dag.addNode(new DAGNode("A"));
        dag.addNode(new DAGNode("B"));
        dag.addNode(new DAGNode("C"));

        dag.addEdge("A", "B");
        dag.addEdge("A", "C");

        return new WorkflowDefinition(
                "workflow-1",
                "Test Workflow",
                1,
                tasks,
                dag
        );
    }

    private WorkflowExecution createExecution() {
        return new WorkflowExecution(createWorkflow());
    }

    @Test
    void shouldCaptureWorkflowMetadata() {

        WorkflowExecution execution = createExecution();

        WorkflowExecutionSnapshot snapshot =
                WorkflowExecutionSnapshot.from(execution);

        assertEquals(execution.getId(), snapshot.getId());
        assertEquals("workflow-1", snapshot.getWorkflowDefinitionId());
        assertEquals("Test Workflow", snapshot.getWorkflowName());
        assertEquals(1, snapshot.getWorkflowVersion());
        assertEquals(WorkflowStatus.CREATED, snapshot.getStatus());
        assertEquals(execution.getCreatedAt(), snapshot.getCreatedAt());
        assertFalse(snapshot.isCancellationRequested());
    }

    @Test
    void shouldCaptureAllTaskExecutions() {

        WorkflowExecution execution = createExecution();

        WorkflowExecutionSnapshot snapshot =
                WorkflowExecutionSnapshot.from(execution);

        assertEquals(3, snapshot.getTaskCount());

        assertTrue(snapshot.getTaskExecution("A").isPresent());
        assertTrue(snapshot.getTaskExecution("B").isPresent());
        assertTrue(snapshot.getTaskExecution("C").isPresent());
    }

    @Test
    void shouldCaptureInitialTaskStatuses() {

        WorkflowExecution execution = createExecution();

        WorkflowExecutionSnapshot snapshot =
                WorkflowExecutionSnapshot.from(execution);

        assertEquals(
                TaskStatus.READY,
                snapshot.getTaskExecution("A").orElseThrow().getStatus()
        );

        assertEquals(
                TaskStatus.PENDING,
                snapshot.getTaskExecution("B").orElseThrow().getStatus()
        );

        assertEquals(
                TaskStatus.PENDING,
                snapshot.getTaskExecution("C").orElseThrow().getStatus()
        );
    }

    @Test
    void shouldPreserveTaskInsertionOrder() {

        WorkflowExecutionSnapshot snapshot =
                WorkflowExecutionSnapshot.from(createExecution());

        assertEquals(
                java.util.List.of("A", "B", "C"),
                snapshot.getTaskExecutionList()
                        .stream()
                        .map(TaskExecutionSnapshot::getTaskId)
                        .toList()
        );
    }

    @Test
    void shouldNotChangeWhenRuntimeExecutionChanges() {

        WorkflowExecution execution = createExecution();

        WorkflowExecutionSnapshot snapshot =
                WorkflowExecutionSnapshot.from(execution);

        execution.startTask("A");

        assertEquals(
                TaskStatus.READY,
                snapshot.getTaskExecution("A").orElseThrow().getStatus()
        );

        assertEquals(
                TaskStatus.RUNNING,
                execution.getTaskStatus("A")
        );
    }

    @Test
    void shouldCaptureCancellationState() {

        WorkflowExecution execution = createExecution();

        execution.cancelWorkflow();

        WorkflowExecutionSnapshot snapshot =
                WorkflowExecutionSnapshot.from(execution);

        assertTrue(snapshot.isCancellationRequested());
        assertEquals(
                WorkflowStatus.CANCELLED,
                snapshot.getStatus()
        );
    }

    @Test
    void shouldReturnEmptyForUnknownTask() {

        WorkflowExecutionSnapshot snapshot =
                WorkflowExecutionSnapshot.from(createExecution());

        assertTrue(
                snapshot.getTaskExecution("UNKNOWN").isEmpty()
        );
    }

    @Test
    void shouldReturnUnmodifiableTaskMap() {

        WorkflowExecutionSnapshot snapshot =
                WorkflowExecutionSnapshot.from(createExecution());

        assertThrows(
                UnsupportedOperationException.class,
                () -> snapshot.getTaskExecutions().put(
                        "D",
                        snapshot.getTaskExecution("A").orElseThrow()
                )
        );
    }

    @Test
    void shouldReturnUnmodifiableTaskList() {

        WorkflowExecutionSnapshot snapshot =
                WorkflowExecutionSnapshot.from(createExecution());

        assertThrows(
                UnsupportedOperationException.class,
                () -> snapshot.getTaskExecutionList().clear()
        );
    }

    @Test
    void shouldRejectNullExecution() {

        assertThrows(
                NullPointerException.class,
                () -> WorkflowExecutionSnapshot.from(null)
        );
    }
}
