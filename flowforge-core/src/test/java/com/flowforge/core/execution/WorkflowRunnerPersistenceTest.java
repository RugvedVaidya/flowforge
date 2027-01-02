
package com.flowforge.core.execution;

import com.flowforge.core.dag.DAG;
import com.flowforge.core.dag.DAGNode;
import com.flowforge.core.task.TaskDefinition;
import com.flowforge.core.workflow.WorkflowDefinition;
import com.flowforge.core.workflow.WorkflowExecution;
import com.flowforge.core.workflow.WorkflowExecutionSnapshot;
import com.flowforge.core.workflow.WorkflowStatus;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.LinkedHashMap;
import java.util.Map;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;

import static org.junit.jupiter.api.Assertions.*;

class WorkflowRunnerPersistenceTest {

    private ExecutorService executorService;
    private ScheduledExecutorService scheduledExecutorService;

    private RetryScheduler retryScheduler;
    private InMemoryWorkflowExecutionRepository repository;
    private WorkflowRunner runner;

    @BeforeEach
    void setUp() {

        executorService = Executors.newFixedThreadPool(2);

        scheduledExecutorService =
                Executors.newSingleThreadScheduledExecutor();

        retryScheduler = new RetryScheduler(scheduledExecutorService);

        repository = new InMemoryWorkflowExecutionRepository();

        runner = new WorkflowRunner(
                executorService,
                retryScheduler,
                repository
        );
    }

    @AfterEach
    void tearDown() {

        if (executorService != null) {
            executorService.shutdownNow();
        }

        if (scheduledExecutorService != null) {
            scheduledExecutorService.shutdownNow();
        }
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
                "Persistence Test Workflow",
                1,
                tasks,
                dag
        );
    }

    @Test
    void shouldSaveWorkflowWhenExecutionStartsAndCompletes() {

        WorkflowExecution execution =
                new WorkflowExecution(createWorkflow());

        Map<String, ContextTaskAction> actions = Map.of(
                "A",
                context -> context.setOutput(
                        "message",
                        "Task A completed"
                ),

                "B",
                context -> context.setOutput(
                        "message",
                        "Task B completed"
                )
        );

        runner.runWithContext(execution, actions).join();

        assertTrue(repository.existsById(execution.getId()));

        WorkflowExecutionSnapshot savedSnapshot =
                repository.findById(execution.getId()).orElseThrow();

        assertEquals(execution.getId(), savedSnapshot.getId());

        assertEquals(
                WorkflowStatus.COMPLETED,
                savedSnapshot.getStatus()
        );

        assertEquals(
                TaskStatus.COMPLETED,
                savedSnapshot.getTaskExecution("A")
                        .orElseThrow()
                        .getStatus()
        );

        assertEquals(
                TaskStatus.COMPLETED,
                savedSnapshot.getTaskExecution("B")
                        .orElseThrow()
                        .getStatus()
        );

        assertEquals(
                "Task A completed",
                savedSnapshot.getTaskExecution("A")
                        .orElseThrow()
                        .getResult()
                        .orElseThrow()
                        .getOutput("message")
        );
    }

    @Test
    void shouldSaveWorkflowWhenExecutionFails() {

        WorkflowExecution execution =
                new WorkflowExecution(createWorkflow());

        Map<String, TaskAction> actions = Map.of(
                "A",
                () -> {
                    throw new IllegalStateException(
                            "Simulated task failure"
                    );
                },

                "B",
                () -> {
                    // This task must not execute because A fails.
                }
        );

        CompletionException exception = assertThrows(
                CompletionException.class,
                () -> runner.run(execution, actions).join()
        );

        assertInstanceOf(
                IllegalStateException.class,
                exception.getCause()
        );

        assertEquals(
                "Simulated task failure",
                exception.getCause().getMessage()
        );

        assertTrue(repository.existsById(execution.getId()));

        WorkflowExecutionSnapshot savedSnapshot =
                repository.findById(execution.getId()).orElseThrow();

        assertEquals(execution.getId(), savedSnapshot.getId());

        assertEquals(
                WorkflowStatus.FAILED,
                savedSnapshot.getStatus()
        );

        assertEquals(
                TaskStatus.FAILED,
                savedSnapshot.getTaskExecution("A")
                        .orElseThrow()
                        .getStatus()
        );

        assertEquals(
                TaskStatus.SKIPPED,
                savedSnapshot.getTaskExecution("B")
                        .orElseThrow()
                        .getStatus()
        );
    }
}
