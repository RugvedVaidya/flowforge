
package com.flowforge.core.execution;

import com.flowforge.core.dag.DAG;
import com.flowforge.core.dag.DAGNode;
import com.flowforge.core.task.TaskDefinition;
import com.flowforge.core.workflow.WorkflowDefinition;
import com.flowforge.core.workflow.WorkflowExecution;
import com.flowforge.core.workflow.WorkflowStatus;

import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.*;

class WorkflowRunnerContextTest {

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
                "context-workflow",
                "Context Workflow",
                1,
                tasks,
                dag
        );
    }

    private WorkflowRunner createRunner(
            ExecutorService executor,
            ScheduledExecutorService scheduler) {

        return new WorkflowRunner(
                executor,
                new RetryScheduler(scheduler)
        );
    }

    @Test
    void shouldPassOutputFromPredecessorToSuccessor() {

        ExecutorService executor =
                Executors.newFixedThreadPool(3);

        ScheduledExecutorService scheduler =
                Executors.newSingleThreadScheduledExecutor();

        try {

            WorkflowExecution execution =
                    new WorkflowExecution(createWorkflow());

            AtomicReference<Object> receivedOutput =
                    new AtomicReference<>();

            Map<String, ContextTaskAction> actions = Map.of(

                    "A", context -> {
                        context.setOutput("customerCount", 500);
                    },

                    "B", context -> {

                        receivedOutput.set(
                                context.getPredecessorOutput(
                                        "A",
                                        "customerCount"
                                )
                        );
                    },

                    "C", context -> {},

                    "D", context -> {}
            );

            WorkflowRunner runner =
                    createRunner(executor, scheduler);

            runner.runWithContext(execution, actions).join();

            assertEquals(500, receivedOutput.get());

            assertEquals(
                    TaskStatus.COMPLETED,
                    execution.getTaskStatus("B")
            );

            assertEquals(
                    WorkflowStatus.COMPLETED,
                    execution.getStatus()
            );

        } finally {

            executor.shutdownNow();
            scheduler.shutdownNow();
        }
    }

    @Test
    void shouldPassSamePredecessorOutputToParallelBranches() {

        ExecutorService executor =
                Executors.newFixedThreadPool(3);

        ScheduledExecutorService scheduler =
                Executors.newSingleThreadScheduledExecutor();

        try {

            WorkflowExecution execution =
                    new WorkflowExecution(createWorkflow());

            AtomicReference<Object> branchBOutput =
                    new AtomicReference<>();

            AtomicReference<Object> branchCOutput =
                    new AtomicReference<>();

            Map<String, ContextTaskAction> actions = Map.of(

                    "A", context -> {
                        context.setOutput("source", "customer-database");
                    },

                    "B", context -> {

                        branchBOutput.set(
                                context.getPredecessorOutput(
                                        "A",
                                        "source"
                                )
                        );

                        context.setOutput("cleaned", true);
                    },

                    "C", context -> {

                        branchCOutput.set(
                                context.getPredecessorOutput(
                                        "A",
                                        "source"
                                )
                        );

                        context.setOutput("valid", true);
                    },

                    "D", context -> {}
            );

            WorkflowRunner runner =
                    createRunner(executor, scheduler);

            runner.runWithContext(execution, actions).join();

            assertEquals(
                    "customer-database",
                    branchBOutput.get()
            );

            assertEquals(
                    "customer-database",
                    branchCOutput.get()
            );

        } finally {

            executor.shutdownNow();
            scheduler.shutdownNow();
        }
    }

    @Test
    void shouldPassMultiplePredecessorResultsToJoinTask() {

        ExecutorService executor =
                Executors.newFixedThreadPool(3);

        ScheduledExecutorService scheduler =
                Executors.newSingleThreadScheduledExecutor();

        try {

            WorkflowExecution execution =
                    new WorkflowExecution(createWorkflow());

            AtomicReference<Integer> finalCount =
                    new AtomicReference<>();

            Map<String, ContextTaskAction> actions = Map.of(

                    "A", context -> {
                        context.setOutput("initialCount", 100);
                    },

                    "B", context -> {

                        Integer count = (Integer)
                                context.getPredecessorOutput(
                                        "A",
                                        "initialCount"
                                );

                        context.setOutput(
                                "cleanedCount",
                                count - 10
                        );
                    },

                    "C", context -> {

                        Integer count = (Integer)
                                context.getPredecessorOutput(
                                        "A",
                                        "initialCount"
                                );

                        context.setOutput(
                                "validatedCount",
                                count - 5
                        );
                    },

                    "D", context -> {

                        Integer cleaned = (Integer)
                                context.getPredecessorOutput(
                                        "B",
                                        "cleanedCount"
                                );

                        Integer validated = (Integer)
                                context.getPredecessorOutput(
                                        "C",
                                        "validatedCount"
                                );

                        finalCount.set(cleaned + validated);

                        context.setOutput(
                                "finalCount",
                                finalCount.get()
                        );
                    }
            );

            WorkflowRunner runner =
                    createRunner(executor, scheduler);

            runner.runWithContext(execution, actions).join();

            assertEquals(185, finalCount.get());

            assertEquals(
                    2,
                    execution.getPredecessorResults("D").size()
            );

            assertEquals(
                    185,
                    execution.getExecution("D")
                            .getResult()
                            .orElseThrow()
                            .getOutput("finalCount")
            );

        } finally {

            executor.shutdownNow();
            scheduler.shutdownNow();
        }
    }

    @Test
    void shouldPublishOnlySuccessfulAttemptOutputAfterRetry() {

        ExecutorService executor =
                Executors.newFixedThreadPool(3);

        ScheduledExecutorService scheduler =
                Executors.newSingleThreadScheduledExecutor();

        try {

            AtomicInteger attempts = new AtomicInteger();

            WorkflowExecution execution =
                    new WorkflowExecution(
                            createWorkflow(),
                            Map.of(
                                    "A",
                                    new RetryPolicy(
                                            2,
                                            Duration.ofMillis(10),
                                            Duration.ofMillis(10),
                                            1L
                                    )
                            )
                    );

            AtomicReference<Object> downstreamOutput =
                    new AtomicReference<>();

            Map<String, ContextTaskAction> actions = Map.of(

                    "A", context -> {

                        int attempt = attempts.incrementAndGet();

                        if (attempt == 1) {

                            context.setOutput(
                                    "value",
                                    "failed-attempt-value"
                            );

                            throw new RuntimeException(
                                    "Temporary failure"
                            );
                        }

                        context.setOutput(
                                "value",
                                "successful-attempt-value"
                        );
                    },

                    "B", context -> {

                        downstreamOutput.set(
                                context.getPredecessorOutput(
                                        "A",
                                        "value"
                                )
                        );
                    },

                    "C", context -> {},

                    "D", context -> {}
            );

            WorkflowRunner runner =
                    createRunner(executor, scheduler);

            runner.runWithContext(execution, actions).join();

            assertEquals(2, attempts.get());

            assertEquals(
                    "successful-attempt-value",
                    downstreamOutput.get()
            );

            assertEquals(
                    2,
                    execution.getExecution("A").getAttemptCount()
            );

            assertEquals(
                    "successful-attempt-value",
                    execution.getExecution("A")
                            .getResult()
                            .orElseThrow()
                            .getOutput("value")
            );

        } finally {

            executor.shutdownNow();
            scheduler.shutdownNow();
        }
    }

    @Test
    void shouldNotPublishOutputsWhenTaskFails() {

        ExecutorService executor =
                Executors.newFixedThreadPool(3);

        ScheduledExecutorService scheduler =
                Executors.newSingleThreadScheduledExecutor();

        try {

            WorkflowExecution execution =
                    new WorkflowExecution(createWorkflow());

            Map<String, ContextTaskAction> actions = Map.of(

                    "A", context -> {

                        context.setOutput(
                                "partialData",
                                "must-not-be-published"
                        );

                        throw new RuntimeException(
                                "Task failed"
                        );
                    },

                    "B", context -> {},

                    "C", context -> {},

                    "D", context -> {}
            );

            WorkflowRunner runner =
                    createRunner(executor, scheduler);

            assertThrows(
                    CompletionException.class,
                    () -> runner.runWithContext(
                            execution,
                            actions
                    ).join()
            );

            assertTrue(
                    execution.getExecution("A")
                            .getResult()
                            .isEmpty()
            );

            assertEquals(
                    TaskStatus.FAILED,
                    execution.getTaskStatus("A")
            );

            assertEquals(
                    TaskStatus.SKIPPED,
                    execution.getTaskStatus("B")
            );

            assertEquals(
                    TaskStatus.SKIPPED,
                    execution.getTaskStatus("C")
            );

            assertEquals(
                    TaskStatus.SKIPPED,
                    execution.getTaskStatus("D")
            );

        } finally {

            executor.shutdownNow();
            scheduler.shutdownNow();
        }
    }

    @Test
    void shouldPreserveLegacyTaskActionExecution() {

        ExecutorService executor =
                Executors.newFixedThreadPool(3);

        ScheduledExecutorService scheduler =
                Executors.newSingleThreadScheduledExecutor();

        try {

            WorkflowExecution execution =
                    new WorkflowExecution(createWorkflow());

            AtomicInteger executions = new AtomicInteger();

            Map<String, TaskAction> actions = Map.of(
                    "A", executions::incrementAndGet,
                    "B", executions::incrementAndGet,
                    "C", executions::incrementAndGet,
                    "D", executions::incrementAndGet
            );

            WorkflowRunner runner =
                    createRunner(executor, scheduler);

            runner.run(execution, actions).join();

            assertEquals(4, executions.get());

            assertEquals(
                    WorkflowStatus.COMPLETED,
                    execution.getStatus()
            );

            assertTrue(
                    execution.getExecution("A")
                            .getResult()
                            .isEmpty()
            );

        } finally {

            executor.shutdownNow();
            scheduler.shutdownNow();
        }
    }
}
