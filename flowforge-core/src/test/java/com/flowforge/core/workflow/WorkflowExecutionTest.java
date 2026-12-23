
package com.flowforge.core.workflow;

import com.flowforge.core.dag.DAG;
import com.flowforge.core.dag.DAGNode;
import com.flowforge.core.execution.TaskStatus;
import com.flowforge.core.task.TaskDefinition;

import org.junit.jupiter.api.Test;

import java.util.LinkedHashMap;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;

class WorkflowExecutionTest {

    private WorkflowDefinition createWorkflow() {

        DAG dag = new DAG();

        Map<String, TaskDefinition> tasks =
                new LinkedHashMap<>();

        String[] taskIds = {"A", "B", "C", "D"};

        for (String taskId : taskIds) {

            TaskDefinition task = new TaskDefinition(
                    taskId,
                    "Task " + taskId
            );

            tasks.put(taskId, task);
            dag.addNode(new DAGNode(taskId));
        }

        dag.addEdge("A", "B");
        dag.addEdge("A", "C");
        dag.addEdge("B", "D");
        dag.addEdge("C", "D");

        return new WorkflowDefinition(
                "workflow-1",
                "Data Processing Workflow",
                1,
                tasks,
                dag
        );
    }

    private WorkflowExecution createExecution() {
        return new WorkflowExecution(createWorkflow());
    }

    @Test
    void shouldInitializeRootTasksAsReady() {

        WorkflowExecution execution = createExecution();

        assertEquals(TaskStatus.READY, execution.getTaskStatus("A"));
        assertEquals(TaskStatus.PENDING, execution.getTaskStatus("B"));
        assertEquals(TaskStatus.PENDING, execution.getTaskStatus("C"));
        assertEquals(TaskStatus.PENDING, execution.getTaskStatus("D"));
    }

    @Test
    void shouldStartReadyTask() {

        WorkflowExecution execution = createExecution();

        execution.startTask("A");

        assertEquals(TaskStatus.RUNNING, execution.getTaskStatus("A"));
    }

    @Test
    void shouldRejectStartingTaskBeforeDependenciesComplete() {

        WorkflowExecution execution = createExecution();

        assertThrows(
                IllegalStateException.class,
                () -> execution.startTask("B")
        );

        assertEquals(TaskStatus.PENDING, execution.getTaskStatus("B"));
    }

    @Test
    void shouldUnlockParallelTasksAfterParentCompletes() {

        WorkflowExecution execution = createExecution();

        execution.startTask("A");
        execution.completeTask("A");

        assertEquals(TaskStatus.COMPLETED, execution.getTaskStatus("A"));
        assertEquals(TaskStatus.READY, execution.getTaskStatus("B"));
        assertEquals(TaskStatus.READY, execution.getTaskStatus("C"));
        assertEquals(TaskStatus.PENDING, execution.getTaskStatus("D"));
    }

    @Test
    void shouldWaitForAllDependenciesBeforeUnlockingTask() {

        WorkflowExecution execution = createExecution();

        execution.startTask("A");
        execution.completeTask("A");

        execution.startTask("B");
        execution.completeTask("B");

        assertEquals(TaskStatus.READY, execution.getTaskStatus("C"));
        assertEquals(TaskStatus.PENDING, execution.getTaskStatus("D"));

        execution.startTask("C");
        execution.completeTask("C");

        assertEquals(TaskStatus.READY, execution.getTaskStatus("D"));
    }

    @Test
    void shouldNotUnlockSuccessorsWhenTaskFails() {

        WorkflowExecution execution = createExecution();

        execution.startTask("A");
        execution.failTask("A", "Source unavailable");

        assertEquals(TaskStatus.FAILED, execution.getTaskStatus("A"));
        assertEquals(TaskStatus.PENDING, execution.getTaskStatus("B"));
        assertEquals(TaskStatus.PENDING, execution.getTaskStatus("C"));
    }

    @Test
    void shouldRejectUnknownTask() {

        WorkflowExecution execution = createExecution();

        assertThrows(
                IllegalArgumentException.class,
                () -> execution.startTask("UNKNOWN")
        );
    }

    @Test
    void shouldReturnImmutableTaskStatusSnapshot() {

        WorkflowExecution execution = createExecution();

        Map<String, TaskStatus> statuses =
                execution.getTaskStatuses();

        assertThrows(
                UnsupportedOperationException.class,
                () -> statuses.put("E", TaskStatus.READY)
        );
    }
}
