
package com.flowforge.core.execution;

import com.flowforge.core.dag.DAG;
import com.flowforge.core.dag.DAGNode;
import com.flowforge.core.task.TaskDefinition;
import com.flowforge.core.workflow.WorkflowDefinition;
import com.flowforge.core.workflow.WorkflowExecution;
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
    private WorkflowRunner workflowRunner;

    @BeforeEach
    void setUp() {
        executorService = Executors.newFixedThreadPool(2);
        scheduledExecutorService =
                Executors.newSingleThreadScheduledExecutor();

        retryScheduler = new RetryScheduler(scheduledExecutorService);
        repository = new InMemoryWorkflowExecutionRepository();

        workflowRunner = new WorkflowRunner(
                executorService,
                retryScheduler,
                repository
        );
    }

    @AfterEach
    void tearDown() {
        executorService.shutdownNow();
        scheduledExecutorService.shutdownNow();
    }

    @Test
    void shouldSaveWorkflowWhenExecutionStartsAndCompletes() {

        WorkflowExecution execution =
                new WorkflowExecution(createWorkflow());

        Map<String, ContextTaskAction> actions =
                new LinkedHashMap<>();

        actions.put("A", context ->
                context.setOutput("message", "Task A completed")
        );

        actions.put("B", context -> {
            Object predecessorOutput =
                    context.getPredecessorOutput("A", "message");

            assertEquals("Task A completed", predecessorOutput);
        });

        workflowRunner.runWithContext(execution, actions).join();

        assertTrue(repository.existsById(execution.getId()));

        WorkflowExecution savedExecution =
                repository.findById(execution.getId()).orElseThrow();

        assertSame(execution, savedExecution);

        assertEquals(
                WorkflowStatus.COMPLETED,
                savedExecution.getStatus()
        );
    }

    @Test
    void shouldSaveWorkflowWhenExecutionFails() {

        WorkflowExecution execution =
                new WorkflowExecution(createWorkflow());

        Map<String, TaskAction> actions =
                new LinkedHashMap<>();

        actions.put("A", () -> {
            throw new IllegalStateException("Simulated task failure");
        });

        actions.put("B", () -> {
            // This task should not execute.
        });

        assertThrows(
                CompletionException.class,
                () -> workflowRunner.run(execution, actions).join()
        );

        assertTrue(repository.existsById(execution.getId()));

        WorkflowExecution savedExecution =
                repository.findById(execution.getId()).orElseThrow();

        assertSame(execution, savedExecution);

        assertEquals(
                WorkflowStatus.FAILED,
                savedExecution.getStatus()
        );
    }

    private WorkflowDefinition createWorkflow() {

        DAG dag = new DAG();

        Map<String, TaskDefinition> tasks =
                new LinkedHashMap<>();

        String[] taskIds = {"A", "B"};

        for (String taskId : taskIds) {
            tasks.put(
                    taskId,
                    new TaskDefinition(taskId, "Task " + taskId)
            );

            dag.addNode(new DAGNode(taskId));
        }

        dag.addEdge("A", "B");

        return new WorkflowDefinition(
                "workflow-persistence-test",
                "Workflow Persistence Test",
                1,
                tasks,
                dag
        );
    }
}
