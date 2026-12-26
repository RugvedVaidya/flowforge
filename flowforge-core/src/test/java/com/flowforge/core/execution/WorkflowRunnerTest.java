
package com.flowforge.core.execution;

import com.flowforge.core.dag.DAG;
import com.flowforge.core.dag.DAGNode;
import com.flowforge.core.task.TaskDefinition;
import com.flowforge.core.workflow.WorkflowDefinition;
import com.flowforge.core.workflow.WorkflowExecution;

import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.*;

class WorkflowRunnerTest {

    private WorkflowDefinition createWorkflow() {

        DAG dag = new DAG();
        Map<String, TaskDefinition> tasks = new LinkedHashMap<>();

        String[] taskIds = {"A", "B", "C", "D"};

        for (String taskId : taskIds) {

            TaskDefinition task = new TaskDefinition(taskId, "Task " + taskId);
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

    private Map<String, TaskAction> createActions() {

        return Map.of(
                "A", () -> System.out.println("Extracting data"),
                "B", () -> System.out.println("Cleaning data"),
                "C", () -> System.out.println("Validating data"),
                "D", () -> System.out.println("Loading data")
        );
    }

    @Test
    void shouldExecuteCompleteWorkflow() {

        ExecutorService executor = Executors.newFixedThreadPool(2);

        try {
            WorkflowExecution execution = new WorkflowExecution(createWorkflow());
            WorkflowRunner runner = new WorkflowRunner(executor);

            runner.run(execution, createActions()).join();

            for (TaskStatus status : execution.getTaskStatuses().values()) {
                assertEquals(TaskStatus.COMPLETED, status);
            }
        } finally {
            executor.shutdownNow();
        }
    }

    @Test
    void shouldRespectTaskDependencies() {

        ExecutorService executor = Executors.newFixedThreadPool(3);

        try {
            WorkflowExecution execution = new WorkflowExecution(createWorkflow());
            List<String> order = Collections.synchronizedList(new ArrayList<>());
            Map<String, TaskAction> actions = Map.of(
                    "A", () -> order.add("A"),
                    "B", () -> order.add("B"),
                    "C", () -> order.add("C"),
                    "D", () -> order.add("D")
            );

            WorkflowRunner runner = new WorkflowRunner(executor);

            runner.run(execution, actions).join();

            assertTrue(order.indexOf("A") < order.indexOf("B"));
            assertTrue(order.indexOf("A") < order.indexOf("C"));
            assertTrue(order.indexOf("B") < order.indexOf("D"));
            assertTrue(order.indexOf("C") < order.indexOf("D"));

        } finally {
            executor.shutdownNow();
        }
    }

    @Test
    void shouldExecuteIndependentTasksConcurrently() throws Exception {

        ExecutorService executor = Executors.newFixedThreadPool(2);

        CountDownLatch branchesStarted = new CountDownLatch(2);
        CountDownLatch releaseBranches = new CountDownLatch(1);

        try {
            WorkflowExecution execution = new WorkflowExecution(createWorkflow());
            TaskAction blockingBranch = () -> {
                branchesStarted.countDown();

                if (!releaseBranches.await(5, TimeUnit.SECONDS)) {
                    throw new IllegalStateException(
                            "Timed out waiting for parallel branches"
                    );
                }
            };

            Map<String, TaskAction> actions = Map.of(
                    "A", () -> {},
                    "B", blockingBranch,
                    "C", blockingBranch,
                    "D", () -> {}
            );

            WorkflowRunner runner = new WorkflowRunner(executor);
            CompletableFuture<Void> future = runner.run(execution, actions);

            assertTrue(branchesStarted.await(5, TimeUnit.SECONDS), "Both independent tasks should start concurrently");

            releaseBranches.countDown();
            future.join();

            assertEquals(TaskStatus.COMPLETED, execution.getTaskStatus("D"));

        } finally {
            releaseBranches.countDown();
            executor.shutdownNow();
        }
    }

    @Test
    void shouldMarkFailedTaskAndPropagateFailure() {

        ExecutorService executor = Executors.newFixedThreadPool(2);

        try {
            WorkflowExecution execution = new WorkflowExecution(createWorkflow());
            Map<String, TaskAction> actions = Map.of(
                    "A", () -> {
                        throw new RuntimeException("Extraction failed");
                    },
                    "B", () -> {},
                    "C", () -> {},
                    "D", () -> {}
            );

            WorkflowRunner runner = new WorkflowRunner(executor);

            assertThrows(CompletionException.class, () -> runner.run(execution, actions).join());
            assertEquals(TaskStatus.FAILED, execution.getTaskStatus("A"));
            assertEquals(TaskStatus.SKIPPED, execution.getTaskStatus("B"));
            assertEquals(TaskStatus.SKIPPED, execution.getTaskStatus("C"));
            assertEquals(TaskStatus.SKIPPED, execution.getTaskStatus("D"));

        } finally {
            executor.shutdownNow();
        }
    }

    @Test
    void shouldRejectMissingTaskActions() {

        ExecutorService executor = Executors.newFixedThreadPool(2);

        try {
            WorkflowExecution execution = new WorkflowExecution(createWorkflow());
            WorkflowRunner runner = new WorkflowRunner(executor);
            assertThrows(IllegalArgumentException.class, () -> runner.run(execution,Map.of("A", () -> {})));
        } finally {
            executor.shutdownNow();
        }
    }

    @Test
    void shouldRejectNullExecutor() {

        assertThrows(NullPointerException.class, () -> new WorkflowRunner(null));
    }


    @Test
    void shouldSkipJoinTaskWhenOneBranchFails() {

        ExecutorService executor = Executors.newFixedThreadPool(3);
        try {
            WorkflowExecution execution = new WorkflowExecution(createWorkflow());

            Map<String, TaskAction> actions = Map.of(
                    "A", () -> {},
                    "B", () -> {throw new RuntimeException("Cleaning failed");},
                    "C", () -> {},
                    "D", () -> {}
            );

            WorkflowRunner runner = new WorkflowRunner(executor);

            assertThrows(CompletionException.class, () -> runner.run(execution, actions).join());
            assertEquals(TaskStatus.COMPLETED, execution.getTaskStatus("A"));
            assertEquals(TaskStatus.FAILED, execution.getTaskStatus("B"));
            assertEquals(TaskStatus.COMPLETED, execution.getTaskStatus("C"));
            assertEquals(TaskStatus.SKIPPED, execution.getTaskStatus("D"));
        } finally {
            executor.shutdownNow();
        }
    }
}
