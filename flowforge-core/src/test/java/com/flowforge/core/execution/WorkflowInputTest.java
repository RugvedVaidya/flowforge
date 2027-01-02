
package com.flowforge.core.execution;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import org.junit.jupiter.api.Test;

import com.flowforge.core.dag.DAG;
import com.flowforge.core.dag.DAGNode;
import com.flowforge.core.task.TaskDefinition;
import com.flowforge.core.workflow.WorkflowDefinition;
import com.flowforge.core.workflow.WorkflowExecution;

class WorkflowInputTest {

    private WorkflowDefinition createWorkflow() {

        DAG dag = new DAG();

        Map<String, TaskDefinition> tasks = new LinkedHashMap<>();

        String[] taskIds = {"A", "B", "C", "D"};

        for (String taskId : taskIds) {

            tasks.put(
                    taskId,
                    new TaskDefinition(taskId, "Task " + taskId)
            );

            dag.addNode(new DAGNode(taskId));
        }

        dag.addEdge("A", "B");
        dag.addEdge("A", "C");
        dag.addEdge("B", "D");
        dag.addEdge("C", "D");

        return new WorkflowDefinition(
                "workflow-input-test",
                "Workflow Input Test",
                1,
                tasks,
                dag
        );
    }

    private WorkflowRunner createRunner(
            ExecutorService executor,
            ScheduledExecutorService scheduledExecutor) {

        return new WorkflowRunner(
                executor,
                new RetryScheduler(scheduledExecutor)
        );
    }

    @Test
    void shouldMakeWorkflowInputsAvailableToTasks() {

        ExecutorService executor =
                Executors.newFixedThreadPool(2);

        ScheduledExecutorService scheduledExecutor =
                Executors.newSingleThreadScheduledExecutor();

        try {

            WorkflowExecution execution =
                    new WorkflowExecution(createWorkflow());

            AtomicReference<Object> capturedCustomerId =
                    new AtomicReference<>();

            AtomicReference<Object> capturedSource =
                    new AtomicReference<>();

            Map<String, ContextTaskAction> actions = Map.of(
                    "A", context -> {
                        capturedCustomerId.set(
                                context.getInput("customerId")
                        );

                        capturedSource.set(
                                context.getInput("source")
                        );
                    },
                    "B", context -> {},
                    "C", context -> {},
                    "D", context -> {}
            );

            Map<String, Object> inputs = Map.of(
                    "customerId", 101,
                    "source", "CRM"
            );

            WorkflowRunner runner =
                    createRunner(executor, scheduledExecutor);

            runner.runWithInputs(
                    execution,
                    actions,
                    inputs
            ).join();

            assertEquals(101, capturedCustomerId.get());
            assertEquals("CRM", capturedSource.get());

        } finally {

            executor.shutdownNow();
            scheduledExecutor.shutdownNow();
        }
    }

    @Test
    void shouldPassSameWorkflowInputsToParallelTasks()
            throws Exception {

        ExecutorService executor =
                Executors.newFixedThreadPool(3);

        ScheduledExecutorService scheduledExecutor =
                Executors.newSingleThreadScheduledExecutor();

        CountDownLatch branchesStarted =
                new CountDownLatch(2);

        CountDownLatch releaseBranches =
                new CountDownLatch(1);

        List<Object> receivedBatchSizes =
                java.util.Collections.synchronizedList(
                        new ArrayList<>()
                );

        try {

            WorkflowExecution execution =
                    new WorkflowExecution(createWorkflow());

            ContextTaskAction parallelAction = context -> {

                receivedBatchSizes.add(
                        context.getInput("batchSize")
                );

                branchesStarted.countDown();

                if (!releaseBranches.await(5, TimeUnit.SECONDS)) {
                    throw new IllegalStateException(
                            "Parallel branches timed out"
                    );
                }
            };

            Map<String, ContextTaskAction> actions = Map.of(
                    "A", context -> {},
                    "B", parallelAction,
                    "C", parallelAction,
                    "D", context -> {}
            );

            WorkflowRunner runner =
                    createRunner(executor, scheduledExecutor);

            var future = runner.runWithInputs(
                    execution,
                    actions,
                    Map.of("batchSize", 500)
            );

            assertTrue(
                    branchesStarted.await(5, TimeUnit.SECONDS),
                    "Both parallel tasks should start"
            );

            releaseBranches.countDown();

            future.join();

            assertEquals(2, receivedBatchSizes.size());
            assertTrue(
                    receivedBatchSizes.stream()
                            .allMatch(value -> value.equals(500))
            );

        } finally {

            releaseBranches.countDown();

            executor.shutdownNow();
            scheduledExecutor.shutdownNow();
        }
    }

    @Test
    void shouldCombineWorkflowInputsWithPredecessorOutputs() {

        ExecutorService executor =
                Executors.newFixedThreadPool(3);

        ScheduledExecutorService scheduledExecutor =
                Executors.newSingleThreadScheduledExecutor();

        try {

            WorkflowExecution execution =
                    new WorkflowExecution(createWorkflow());

            AtomicReference<Object> capturedCustomerId =
                    new AtomicReference<>();

            AtomicReference<Object> capturedExtractedData =
                    new AtomicReference<>();

            Map<String, ContextTaskAction> actions = Map.of(
                    "A", context -> {
                        context.setOutput(
                                "extractedData",
                                "customer-records"
                        );
                    },
                    "B", context -> {
                        capturedCustomerId.set(
                                context.getInput("customerId")
                        );

                        capturedExtractedData.set(
                                context.getPredecessorOutput(
                                        "A",
                                        "extractedData"
                                )
                        );
                    },
                    "C", context -> {},
                    "D", context -> {}
            );

            WorkflowRunner runner =
                    createRunner(executor, scheduledExecutor);

            runner.runWithInputs(
                    execution,
                    actions,
                    Map.of("customerId", 202)
            ).join();

            assertEquals(202, capturedCustomerId.get());

            assertEquals(
                    "customer-records",
                    capturedExtractedData.get()
            );

        } finally {

            executor.shutdownNow();
            scheduledExecutor.shutdownNow();
        }
    }

    @Test
    void shouldPreserveInputSnapshotWhenOriginalMapChanges()
            throws Exception {

        ExecutorService executor =
                Executors.newFixedThreadPool(2);

        ScheduledExecutorService scheduledExecutor =
                Executors.newSingleThreadScheduledExecutor();

        CountDownLatch taskStarted = new CountDownLatch(1);
        CountDownLatch releaseTask = new CountDownLatch(1);

        try {

            WorkflowExecution execution =
                    new WorkflowExecution(createWorkflow());

            Map<String, Object> originalInputs =
                    new HashMap<>();

            originalInputs.put("customerId", 101);

            AtomicReference<Object> capturedValue =
                    new AtomicReference<>();

            Map<String, ContextTaskAction> actions = Map.of(
                    "A", context -> {

                        taskStarted.countDown();

                        if (!releaseTask.await(5, TimeUnit.SECONDS)) {
                            throw new IllegalStateException(
                                    "Task was not released"
                            );
                        }

                        capturedValue.set(
                                context.getInput("customerId")
                        );
                    },
                    "B", context -> {},
                    "C", context -> {},
                    "D", context -> {}
            );

            WorkflowRunner runner =
                    createRunner(executor, scheduledExecutor);

            var future = runner.runWithInputs(
                    execution,
                    actions,
                    originalInputs
            );

            assertTrue(
                    taskStarted.await(5, TimeUnit.SECONDS),
                    "Task A should start"
            );

            originalInputs.put("customerId", 999);

            releaseTask.countDown();

            future.join();

            assertEquals(101, capturedValue.get());

        } finally {

            releaseTask.countDown();

            executor.shutdownNow();
            scheduledExecutor.shutdownNow();
        }
    }

    @Test
    void shouldPassSameWorkflowInputsAcrossRetryAttempts() {

        ExecutorService executor =
                Executors.newFixedThreadPool(2);

        ScheduledExecutorService scheduledExecutor =
                Executors.newSingleThreadScheduledExecutor();

        try {

            AtomicInteger attempts = new AtomicInteger();

            List<Object> receivedValues =
                    java.util.Collections.synchronizedList(
                            new ArrayList<>()
                    );

            Map<String, RetryPolicy> retryPolicies = Map.of(
                    "A",
                    new RetryPolicy(
                            2,
                            Duration.ofMillis(10),
                            Duration.ofMillis(10),
                            1
                    )
            );

            WorkflowExecution execution =
                    new WorkflowExecution(
                            createWorkflow(),
                            retryPolicies
                    );

            Map<String, ContextTaskAction> actions = Map.of(
                    "A", context -> {

                        receivedValues.add(
                                context.getInput("customerId")
                        );

                        if (attempts.incrementAndGet() == 1) {
                            throw new RuntimeException(
                                    "Temporary failure"
                            );
                        }
                    },
                    "B", context -> {},
                    "C", context -> {},
                    "D", context -> {}
            );

            WorkflowRunner runner =
                    createRunner(executor, scheduledExecutor);

            runner.runWithInputs(
                    execution,
                    actions,
                    Map.of("customerId", 303)
            ).join();

            assertEquals(2, attempts.get());

            assertEquals(
                    List.of(303, 303),
                    receivedValues
            );

            assertEquals(
                    TaskStatus.COMPLETED,
                    execution.getTaskStatus("A")
            );

        } finally {

            executor.shutdownNow();
            scheduledExecutor.shutdownNow();
        }
    }

    @Test
    void shouldRejectNullWorkflowInputs() {

        ExecutorService executor =
                Executors.newFixedThreadPool(2);

        ScheduledExecutorService scheduledExecutor =
                Executors.newSingleThreadScheduledExecutor();

        try {

            WorkflowExecution execution =
                    new WorkflowExecution(createWorkflow());

            WorkflowRunner runner =
                    createRunner(executor, scheduledExecutor);

            Map<String, ContextTaskAction> actions = Map.of(
                    "A", context -> {},
                    "B", context -> {},
                    "C", context -> {},
                    "D", context -> {}
            );

            assertThrows(
                    NullPointerException.class,
                    () -> runner.runWithInputs(
                            execution,
                            actions,
                            null
                    )
            );

        } finally {

            executor.shutdownNow();
            scheduledExecutor.shutdownNow();
        }
    }

    @Test
    void shouldRejectBlankWorkflowInputKeys() {

        ExecutorService executor =
                Executors.newFixedThreadPool(2);

        ScheduledExecutorService scheduledExecutor =
                Executors.newSingleThreadScheduledExecutor();

        try {

            WorkflowExecution execution =
                    new WorkflowExecution(createWorkflow());

            WorkflowRunner runner =
                    createRunner(executor, scheduledExecutor);

            Map<String, ContextTaskAction> actions = Map.of(
                    "A", context -> {},
                    "B", context -> {},
                    "C", context -> {},
                    "D", context -> {}
            );

            Map<String, Object> invalidInputs =
                    new HashMap<>();

            invalidInputs.put(" ", "invalid");

            assertThrows(
                    IllegalArgumentException.class,
                    () -> runner.runWithInputs(
                            execution,
                            actions,
                            invalidInputs
                    )
            );

        } finally {

            executor.shutdownNow();
            scheduledExecutor.shutdownNow();
        }
    }

    @Test
    void shouldSupportContextExecutionWithoutExplicitInputs() {

        ExecutorService executor =
                Executors.newFixedThreadPool(2);

        ScheduledExecutorService scheduledExecutor =
                Executors.newSingleThreadScheduledExecutor();

        try {

            WorkflowExecution execution =
                    new WorkflowExecution(createWorkflow());

            AtomicReference<Boolean> inputExists =
                    new AtomicReference<>();

            Map<String, ContextTaskAction> actions = Map.of(
                    "A", context -> {
                        inputExists.set(
                                context.hasInput("customerId")
                        );
                    },
                    "B", context -> {},
                    "C", context -> {},
                    "D", context -> {}
            );

            WorkflowRunner runner =
                    createRunner(executor, scheduledExecutor);

            runner.runWithContext(
                    execution,
                    actions
            ).join();

            assertEquals(Boolean.FALSE, inputExists.get());

            assertEquals(
                    TaskStatus.COMPLETED,
                    execution.getTaskStatus("A")
            );

        } finally {

            executor.shutdownNow();
            scheduledExecutor.shutdownNow();
        }
    }
}
