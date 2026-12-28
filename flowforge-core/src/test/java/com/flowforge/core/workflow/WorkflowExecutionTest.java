
package com.flowforge.core.workflow;

import com.flowforge.core.dag.DAG;
import com.flowforge.core.dag.DAGNode;
import com.flowforge.core.execution.RetryPolicy;
import com.flowforge.core.execution.TaskStatus;
import com.flowforge.core.task.TaskDefinition;

import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;

class WorkflowExecutionTest {

    private WorkflowDefinition createWorkflow() {

        DAG dag = new DAG();

        Map<String, TaskDefinition> tasks = new LinkedHashMap<>();
        String[] taskIds = {"A", "B", "C", "D"};

        for (String taskId : taskIds) {
            TaskDefinition task =
                    new TaskDefinition(taskId, "Task " + taskId);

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

        Map<String, TaskStatus> statuses = execution.getTaskStatuses();

        assertThrows(
                UnsupportedOperationException.class,
                () -> statuses.put("E", TaskStatus.READY)
        );
    }

    // WORKFLOW LIFECYCLE TESTS

    @Test
    void shouldInitializeWorkflowAsCreated() {

        WorkflowExecution execution = createExecution();

        assertEquals(
                WorkflowStatus.CREATED,
                execution.getStatus()
        );
    }

    @Test
    void shouldMarkWorkflowAsRunningWhenTaskStarts() {

        WorkflowExecution execution = createExecution();

        execution.startTask("A");

        assertEquals(
                WorkflowStatus.RUNNING,
                execution.getStatus()
        );
    }

    @Test
    void shouldMarkWorkflowAsCompletedWhenAllTasksComplete() {

        WorkflowExecution execution = createExecution();

        execution.startTask("A");
        execution.completeTask("A");

        execution.startTask("B");
        execution.completeTask("B");

        execution.startTask("C");
        execution.completeTask("C");

        execution.startTask("D");
        execution.completeTask("D");

        assertEquals(
                WorkflowStatus.COMPLETED,
                execution.getStatus()
        );
    }

    @Test
    void shouldMarkWorkflowAsFailedWhenTaskFails() {

        WorkflowExecution execution = createExecution();

        execution.startTask("A");
        execution.failTask("A", "Database unavailable");

        assertEquals(
                WorkflowStatus.FAILED,
                execution.getStatus()
        );
    }

    
    @Test
    void shouldMarkWorkflowAsCancelledWhenTaskIsCancelled() {

        WorkflowExecution execution = createExecution();

        execution.cancelTask("A");

        assertEquals(
                TaskStatus.CANCELLED,
                execution.getTaskStatus("A")
        );

        assertEquals(
                WorkflowStatus.CANCELLED,
                execution.getStatus()
        );
    }


    @Test
    void shouldRemainRunningWhileTaskIsWaitingForRetry() {

        Map<String, RetryPolicy> retryPolicies = Map.of(
                "A",
                new RetryPolicy(
                        3,
                        Duration.ofMillis(100),
                        Duration.ofSeconds(1),
                        2L
                )
        );

        WorkflowExecution execution =
                new WorkflowExecution(createWorkflow(), retryPolicies);

        execution.startTask("A");
        execution.failTask("A", "Temporary failure");

        assertEquals(
                TaskStatus.RETRY_WAITING,
                execution.getTaskStatus("A")
        );

        assertEquals(
                WorkflowStatus.RUNNING,
                execution.getStatus()
        );
    }

    @Test
    void shouldNotChangeTerminalWorkflowStatus() {

        WorkflowExecution execution = createExecution();

        execution.startTask("A");
        execution.failTask("A", "Permanent failure");

        assertEquals(
                WorkflowStatus.FAILED,
                execution.getStatus()
        );

        assertThrows(
                IllegalStateException.class,
                () -> execution.startTask("B")
        );

        assertEquals(
                WorkflowStatus.FAILED,
                execution.getStatus()
        );
    }


    @Test
    void shouldCancelEntireWorkflowWhenNoTasksAreRunning() {

        WorkflowExecution execution = createExecution();

        execution.cancelWorkflow();

        assertEquals(WorkflowStatus.CANCELLED, execution.getStatus());

        for (TaskStatus taskStatus : execution.getTaskStatuses().values()) {
            assertEquals(TaskStatus.CANCELLED, taskStatus);
        }
    }

    @Test
    void shouldEnterCancellingStateWhenRunningTaskReceivesCancellationRequest() {

        WorkflowExecution execution = createExecution();

        execution.startTask("A");

        execution.cancelWorkflow();

        assertEquals(WorkflowStatus.CANCELLING, execution.getStatus());

        assertEquals(
                TaskStatus.RUNNING,
                execution.getTaskStatus("A")
        );

        assertTrue(execution.isTaskCancellationRequested("A"));

        assertEquals(TaskStatus.CANCELLED, execution.getTaskStatus("B"));
        assertEquals(TaskStatus.CANCELLED, execution.getTaskStatus("C"));
        assertEquals(TaskStatus.CANCELLED, execution.getTaskStatus("D"));
    }

    @Test
    void shouldMarkWorkflowCancelledAfterRunningTasksStop() {

        WorkflowExecution execution = createExecution();

        execution.startTask("A");
        execution.cancelWorkflow();

        assertEquals(WorkflowStatus.CANCELLING, execution.getStatus());

        execution.markTaskCancelled("A");

        assertEquals(
                TaskStatus.CANCELLED,
                execution.getTaskStatus("A")
        );

        assertEquals(
                WorkflowStatus.CANCELLED,
                execution.getStatus()
        );
    }

    @Test
    void shouldNotAllowTasksToStartAfterWorkflowCancellation() {

        WorkflowExecution execution = createExecution();

        execution.cancelWorkflow();

        assertThrows(
                IllegalStateException.class,
                () -> execution.startTask("A")
        );

        assertEquals(WorkflowStatus.CANCELLED, execution.getStatus());
    }

}
