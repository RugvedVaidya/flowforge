
package com.flowforge.core.execution;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;
import static org.junit.jupiter.api.Assertions.assertFalse;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import org.junit.jupiter.api.Test;

import com.flowforge.core.dag.DAG;
import com.flowforge.core.dag.DAGNode;
import com.flowforge.core.task.TaskDefinition;
import com.flowforge.core.workflow.WorkflowDefinition;
import com.flowforge.core.workflow.WorkflowExecution;
import com.flowforge.core.workflow.WorkflowStatus;

class WorkflowRunnerTest {

    private WorkflowDefinition createWorkflow() {

        DAG dag = new DAG();

        Map<String, TaskDefinition> tasks =
                new LinkedHashMap<>();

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

    private Map<String, TaskAction> createActions() {

        return Map.of(
                "A", () -> System.out.println("Extracting data"),
                "B", () -> System.out.println("Cleaning data"),
                "C", () -> System.out.println("Validating data"),
                "D", () -> System.out.println("Loading data")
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
    void shouldExecuteCompleteWorkflow() {

        ExecutorService executor =
                Executors.newFixedThreadPool(2);

        ScheduledExecutorService scheduledExecutor =
                Executors.newSingleThreadScheduledExecutor();

        try {

            WorkflowExecution execution =
                    new WorkflowExecution(createWorkflow());

            WorkflowRunner runner =
                    createRunner(executor, scheduledExecutor);

            runner.run(execution, createActions()).join();

            for (TaskStatus status :
                    execution.getTaskStatuses().values()) {

                assertEquals(TaskStatus.COMPLETED, status);
            }

        } finally {

            executor.shutdownNow();
            scheduledExecutor.shutdownNow();
        }
    }

    @Test
    void shouldRespectTaskDependencies() {

        ExecutorService executor =
                Executors.newFixedThreadPool(3);

        ScheduledExecutorService scheduledExecutor =
                Executors.newSingleThreadScheduledExecutor();

        try {

            WorkflowExecution execution =
                    new WorkflowExecution(createWorkflow());

            List<String> order =
                    Collections.synchronizedList(new ArrayList<>());

            Map<String, TaskAction> actions = Map.of(
                    "A", () -> order.add("A"),
                    "B", () -> order.add("B"),
                    "C", () -> order.add("C"),
                    "D", () -> order.add("D")
            );

            WorkflowRunner runner =
                    createRunner(executor, scheduledExecutor);

            runner.run(execution, actions).join();

            assertTrue(order.indexOf("A") < order.indexOf("B"));
            assertTrue(order.indexOf("A") < order.indexOf("C"));
            assertTrue(order.indexOf("B") < order.indexOf("D"));
            assertTrue(order.indexOf("C") < order.indexOf("D"));

        } finally {

            executor.shutdownNow();
            scheduledExecutor.shutdownNow();
        }
    }

    @Test
    void shouldExecuteIndependentTasksConcurrently()
            throws Exception {

        ExecutorService executor =
                Executors.newFixedThreadPool(2);

        ScheduledExecutorService scheduledExecutor =
                Executors.newSingleThreadScheduledExecutor();

        CountDownLatch branchesStarted =
                new CountDownLatch(2);

        CountDownLatch releaseBranches =
                new CountDownLatch(1);

        try {

            WorkflowExecution execution =
                    new WorkflowExecution(createWorkflow());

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

            WorkflowRunner runner =
                    createRunner(executor, scheduledExecutor);

            CompletableFuture<Void> future =
                    runner.run(execution, actions);

            assertTrue(
                    branchesStarted.await(5, TimeUnit.SECONDS),
                    "Both independent tasks should start concurrently"
            );

            releaseBranches.countDown();

            future.join();

            assertEquals(
                    TaskStatus.COMPLETED,
                    execution.getTaskStatus("D")
            );

        } finally {

            releaseBranches.countDown();

            executor.shutdownNow();
            scheduledExecutor.shutdownNow();
        }
    }

    @Test
    void shouldMarkFailedTaskAndPropagateFailure() {

        ExecutorService executor =
                Executors.newFixedThreadPool(2);

        ScheduledExecutorService scheduledExecutor =
                Executors.newSingleThreadScheduledExecutor();

        try {

            WorkflowExecution execution =
                    new WorkflowExecution(createWorkflow());

            Map<String, TaskAction> actions = Map.of(
                    "A", () -> {
                        throw new RuntimeException("Extraction failed");
                    },
                    "B", () -> {},
                    "C", () -> {},
                    "D", () -> {}
            );

            WorkflowRunner runner =
                    createRunner(executor, scheduledExecutor);

            assertThrows(
                    CompletionException.class,
                    () -> runner.run(execution, actions).join()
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
            scheduledExecutor.shutdownNow();
        }
    }

    @Test
    void shouldRejectMissingTaskActions() {

        ExecutorService executor =
                Executors.newFixedThreadPool(2);

        ScheduledExecutorService scheduledExecutor =
                Executors.newSingleThreadScheduledExecutor();

        try {

            WorkflowExecution execution =
                    new WorkflowExecution(createWorkflow());

            WorkflowRunner runner =
                    createRunner(executor, scheduledExecutor);

            assertThrows(
                    IllegalArgumentException.class,
                    () -> runner.run(
                            execution,
                            Map.of("A", () -> {})
                    )
            );

        } finally {

            executor.shutdownNow();
            scheduledExecutor.shutdownNow();
        }
    }

    @Test
    void shouldRejectNullExecutor() {

        ScheduledExecutorService scheduledExecutor =
                Executors.newSingleThreadScheduledExecutor();

        try {

            RetryScheduler retryScheduler =
                    new RetryScheduler(scheduledExecutor);

            assertThrows(
                    NullPointerException.class,
                    () -> new WorkflowRunner(null, retryScheduler)
            );

        } finally {

            scheduledExecutor.shutdownNow();
        }
    }

    @Test
    void shouldSkipJoinTaskWhenOneBranchFails() {

        ExecutorService executor =
                Executors.newFixedThreadPool(3);

        ScheduledExecutorService scheduledExecutor =
                Executors.newSingleThreadScheduledExecutor();

        try {

            WorkflowExecution execution =
                    new WorkflowExecution(createWorkflow());

            Map<String, TaskAction> actions = Map.of(
                    "A", () -> {},
                    "B", () -> {
                        throw new RuntimeException("Cleaning failed");
                    },
                    "C", () -> {},
                    "D", () -> {}
            );

            WorkflowRunner runner =
                    createRunner(executor, scheduledExecutor);

            assertThrows(
                    CompletionException.class,
                    () -> runner.run(execution, actions).join()
            );

            assertEquals(
                    TaskStatus.COMPLETED,
                    execution.getTaskStatus("A")
            );

            assertEquals(
                    TaskStatus.FAILED,
                    execution.getTaskStatus("B")
            );

            assertEquals(
                    TaskStatus.COMPLETED,
                    execution.getTaskStatus("C")
            );

            assertEquals(
                    TaskStatus.SKIPPED,
                    execution.getTaskStatus("D")
            );

        } finally {

            executor.shutdownNow();
            scheduledExecutor.shutdownNow();
        }
    }

    @Test
    void shouldRetryTaskOnceAndCompleteSuccessfully() {

        ExecutorService executor =
                Executors.newFixedThreadPool(2);

        ScheduledExecutorService scheduledExecutor =
                Executors.newSingleThreadScheduledExecutor();

        try {

            AtomicInteger attempts = new AtomicInteger();

            Map<String, RetryPolicy> retryPolicies = Map.of(
                    "A", new RetryPolicy(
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

            Map<String, TaskAction> actions = Map.of(
                    "A", () -> {
                        if (attempts.incrementAndGet() == 1) {
                            throw new RuntimeException("Temporary failure");
                        }
                    },
                    "B", () -> {},
                    "C", () -> {},
                    "D", () -> {}
            );

            WorkflowRunner runner =
                    createRunner(executor, scheduledExecutor);

            runner.run(execution, actions).join();

            assertEquals(2, attempts.get());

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
    void shouldRetryTaskTwiceAndCompleteOnThirdAttempt() {

        ExecutorService executor =
                Executors.newFixedThreadPool(2);

        ScheduledExecutorService scheduledExecutor =
                Executors.newSingleThreadScheduledExecutor();

        try {

            AtomicInteger attempts = new AtomicInteger();

            Map<String, RetryPolicy> retryPolicies = Map.of(
                    "A", new RetryPolicy(
                            3,
                            Duration.ofMillis(10),
                            Duration.ofMillis(20),
                            2
                    )
            );

            WorkflowExecution execution =
                    new WorkflowExecution(
                            createWorkflow(),
                            retryPolicies
                    );

            Map<String, TaskAction> actions = Map.of(
                    "A", () -> {

                        int currentAttempt =
                                attempts.incrementAndGet();

                        if (currentAttempt <= 2) {
                            throw new RuntimeException("Temporary failure");
                        }
                    },
                    "B", () -> {},
                    "C", () -> {},
                    "D", () -> {}
            );

            WorkflowRunner runner =
                    createRunner(executor, scheduledExecutor);

            runner.run(execution, actions).join();

            assertEquals(3, attempts.get());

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
    void shouldFailTaskAfterExhaustingAllRetries() {

        ExecutorService executor =
                Executors.newFixedThreadPool(2);

        ScheduledExecutorService scheduledExecutor =
                Executors.newSingleThreadScheduledExecutor();

        try {

            AtomicInteger attempts = new AtomicInteger();

            Map<String, RetryPolicy> retryPolicies = Map.of(
                    "A", new RetryPolicy(
                            3,
                            Duration.ofMillis(10),
                            Duration.ofMillis(20),
                            2
                    )
            );

            WorkflowExecution execution =
                    new WorkflowExecution(
                            createWorkflow(),
                            retryPolicies
                    );

            Map<String, TaskAction> actions = Map.of(
                    "A", () -> {
                        attempts.incrementAndGet();
                        throw new RuntimeException("Permanent failure");
                    },
                    "B", () -> {},
                    "C", () -> {},
                    "D", () -> {}
            );

            WorkflowRunner runner =
                    createRunner(executor, scheduledExecutor);

            assertThrows(
                    CompletionException.class,
                    () -> runner.run(execution, actions).join()
            );

            assertEquals(3, attempts.get());

            assertEquals(
                    TaskStatus.FAILED,
                    execution.getTaskStatus("A")
            );

        } finally {

            executor.shutdownNow();
            scheduledExecutor.shutdownNow();
        }
    }

    @Test
    void shouldExecuteDownstreamTasksAfterPredecessorRetrySucceeds() {

        ExecutorService executor =
                Executors.newFixedThreadPool(3);

        ScheduledExecutorService scheduledExecutor =
                Executors.newSingleThreadScheduledExecutor();

        try {

            AtomicInteger attempts = new AtomicInteger();

            AtomicInteger downstreamExecutions =
                    new AtomicInteger();

            Map<String, RetryPolicy> retryPolicies = Map.of(
                    "A", new RetryPolicy(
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

            Map<String, TaskAction> actions = Map.of(
                    "A", () -> {
                        if (attempts.incrementAndGet() == 1) {
                            throw new RuntimeException("Temporary failure");
                        }
                    },
                    "B", downstreamExecutions::incrementAndGet,
                    "C", () -> {},
                    "D", () -> {}
            );

            WorkflowRunner runner =
                    createRunner(executor, scheduledExecutor);

            runner.run(execution, actions).join();

            assertEquals(2, attempts.get());
            assertEquals(1, downstreamExecutions.get());

            assertEquals(
                    TaskStatus.COMPLETED,
                    execution.getTaskStatus("A")
            );

            assertEquals(
                    TaskStatus.COMPLETED,
                    execution.getTaskStatus("B")
            );

            assertEquals(
                    TaskStatus.COMPLETED,
                    execution.getTaskStatus("C")
            );

            assertEquals(
                    TaskStatus.COMPLETED,
                    execution.getTaskStatus("D")
            );

        } finally {

            executor.shutdownNow();
            scheduledExecutor.shutdownNow();
        }
    }

    @Test
    void shouldSkipDownstreamTasksWhenRetriesAreExhausted() {

        ExecutorService executor =
                Executors.newFixedThreadPool(3);

        ScheduledExecutorService scheduledExecutor =
                Executors.newSingleThreadScheduledExecutor();

        try {

            AtomicInteger attempts = new AtomicInteger();

            AtomicInteger downstreamExecutions =
                    new AtomicInteger();

            Map<String, RetryPolicy> retryPolicies = Map.of(
                    "A", new RetryPolicy(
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

            Map<String, TaskAction> actions = Map.of(
                    "A", () -> {
                        attempts.incrementAndGet();
                        throw new RuntimeException("Permanent failure");
                    },
                    "B", downstreamExecutions::incrementAndGet,
                    "C", downstreamExecutions::incrementAndGet,
                    "D", downstreamExecutions::incrementAndGet
            );

            WorkflowRunner runner =
                    createRunner(executor, scheduledExecutor);

            assertThrows(
                    CompletionException.class,
                    () -> runner.run(execution, actions).join()
            );

            assertEquals(2, attempts.get());
            assertEquals(0, downstreamExecutions.get());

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
            scheduledExecutor.shutdownNow();
        }
    }

    @Test
    void shouldCancelRunningTaskWhenWorkflowIsCancelled()
            throws Exception {

        ExecutorService executor =
                Executors.newFixedThreadPool(2);

        ScheduledExecutorService scheduledExecutor =
                Executors.newSingleThreadScheduledExecutor();

        CountDownLatch taskStarted =
                new CountDownLatch(1);

        CountDownLatch taskInterrupted =
                new CountDownLatch(1);

        try {

            WorkflowExecution execution =
                    new WorkflowExecution(createWorkflow());

            WorkflowRunner runner =
                    createRunner(executor, scheduledExecutor);

            TaskAction blockingAction = () -> {

                taskStarted.countDown();

                try {

                    Thread.sleep(10_000);

                } catch (InterruptedException exception) {

                    taskInterrupted.countDown();

                    throw exception;
                }
            };

            Map<String, TaskAction> actions = Map.of(
                    "A", blockingAction,
                    "B", () -> {},
                    "C", () -> {},
                    "D", () -> {}
            );

            CompletableFuture<Void> future =
                    runner.run(execution, actions);

            assertTrue(
                    taskStarted.await(2, TimeUnit.SECONDS),
                    "Task A should start"
            );

            runner.cancel(execution);

            assertTrue(
                    taskInterrupted.await(2, TimeUnit.SECONDS),
                    "Running task should receive interruption"
            );

            assertThrows(
                    ExecutionException.class,
                    () -> future.get(2, TimeUnit.SECONDS)
            );

            assertEquals(
                    TaskStatus.CANCELLED,
                    execution.getTaskStatus("A")
            );

            assertEquals(
                    WorkflowStatus.CANCELLED,
                    execution.getStatus()
            );

        } finally {

            executor.shutdownNow();
            scheduledExecutor.shutdownNow();
        }
    }

    @Test
    void shouldCancelPendingRetryWhenWorkflowIsCancelled()
            throws Exception {

        ExecutorService executor =
                Executors.newFixedThreadPool(2);

        ScheduledExecutorService scheduledExecutor =
                Executors.newSingleThreadScheduledExecutor();

        try {

            AtomicInteger attempts = new AtomicInteger();

            CountDownLatch firstAttemptCompleted =
                    new CountDownLatch(1);

            /*
             * A has two allowed attempts.
             * Its retry is delayed for five seconds,
             * giving this test time to cancel the workflow.
             */
            Map<String, RetryPolicy> retryPolicies = Map.of(
                    "A", new RetryPolicy(
                            2,
                            Duration.ofSeconds(5),
                            Duration.ofSeconds(5),
                            1
                    )
            );

            WorkflowExecution execution =
                    new WorkflowExecution(
                            createWorkflow(),
                            retryPolicies
                    );

            WorkflowRunner runner =
                    createRunner(executor, scheduledExecutor);

            TaskAction retryingAction = () -> {

                attempts.incrementAndGet();

                firstAttemptCompleted.countDown();

                throw new RuntimeException("Temporary failure");
            };

            Map<String, TaskAction> actions = Map.of(
                    "A", retryingAction,
                    "B", () -> {},
                    "C", () -> {},
                    "D", () -> {}
            );

            CompletableFuture<Void> future =
                    runner.run(execution, actions);

            assertTrue(
                    firstAttemptCompleted.await(2, TimeUnit.SECONDS),
                    "First attempt did not execute"
            );

            /*
             * Wait until the failed attempt has transitioned
             * into RETRY_WAITING.
             */
            long deadline =
                    System.nanoTime()
                            + TimeUnit.SECONDS.toNanos(2);

            while (execution.getTaskStatus("A")
                    != TaskStatus.RETRY_WAITING) {

                if (System.nanoTime() >= deadline) {

                    fail(
                            "Task did not enter RETRY_WAITING"
                    );
                }

                Thread.sleep(10);
            }

            assertEquals(
                    TaskStatus.RETRY_WAITING,
                    execution.getTaskStatus("A")
            );

            /*
             * Cancel before the five-second retry delay expires.
             */
            runner.cancel(execution);

            /*
             * Verify that the overall workflow future completes
             * exceptionally instead of waiting for the retry timer.
             */
            boolean completedExceptionally =
                    future.handle(
                            (result, throwable) -> throwable != null
                    ).get(2, TimeUnit.SECONDS);

            assertTrue(
                    completedExceptionally,
                    "Cancelled workflow should complete exceptionally"
            );

            /*
             * The second attempt must never execute.
             */
            assertEquals(1, attempts.get());

            assertEquals(
                    TaskStatus.CANCELLED,
                    execution.getTaskStatus("A")
            );

            assertEquals(
                    WorkflowStatus.CANCELLED,
                    execution.getStatus()
            );

        } finally {

            executor.shutdownNow();
            scheduledExecutor.shutdownNow();
        }
    }


@Test
void shouldCompleteTaskBeforeTimeout() {

    ExecutorService executor =
            Executors.newFixedThreadPool(2);

    ScheduledExecutorService scheduledExecutor =
            Executors.newSingleThreadScheduledExecutor();

    try {

        WorkflowExecution execution =
                new WorkflowExecution(createWorkflow());

        WorkflowRunner runner =
                createRunner(executor, scheduledExecutor);

        runner.run(
                execution,
                createActions(),
                Map.of(
                        "A", Duration.ofSeconds(5),
                        "B", Duration.ofSeconds(5),
                        "C", Duration.ofSeconds(5),
                        "D", Duration.ofSeconds(5)
                )
        ).join();

        assertEquals(
                TaskStatus.COMPLETED,
                execution.getTaskStatus("A")
        );

        assertEquals(
                WorkflowStatus.COMPLETED,
                execution.getStatus()
        );

        assertEquals(
                TaskAttemptStatus.SUCCEEDED,
                execution.getExecution("A")
                        .getAttempts()
                        .get(0)
                        .getStatus()
        );

    } finally {

        executor.shutdownNow();
        scheduledExecutor.shutdownNow();
    }
}

@Test
void shouldTimeOutTaskWhenExecutionExceedsLimit() {

    ExecutorService executor =
            Executors.newFixedThreadPool(2);

    ScheduledExecutorService scheduledExecutor =
            Executors.newSingleThreadScheduledExecutor();

    try {

        WorkflowExecution execution =
                new WorkflowExecution(createWorkflow());

        WorkflowRunner runner =
                createRunner(executor, scheduledExecutor);

        TaskAction blockingAction = () -> {
            Thread.sleep(5_000);
        };

        Map<String, TaskAction> actions = Map.of(
                "A", blockingAction,
                "B", () -> {},
                "C", () -> {},
                "D", () -> {}
        );

        assertThrows(
                CompletionException.class,
                () -> runner.run(
                        execution,
                        actions,
                        Map.of(
                                "A", Duration.ofMillis(200)
                        )
                ).join()
        );

        assertEquals(
                TaskStatus.TIMED_OUT,
                execution.getTaskStatus("A")
        );

        assertEquals(
                TaskAttemptStatus.TIMED_OUT,
                execution.getExecution("A")
                        .getAttempts()
                        .get(0)
                        .getStatus()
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

        assertEquals(
                WorkflowStatus.FAILED,
                execution.getStatus()
        );

    } finally {

        executor.shutdownNow();
        scheduledExecutor.shutdownNow();
    }
}

@Test
void shouldRetryTimedOutTaskAndCompleteSuccessfully() {

    ExecutorService executor =
            Executors.newFixedThreadPool(2);

    ScheduledExecutorService scheduledExecutor =
            Executors.newSingleThreadScheduledExecutor();

    try {

        AtomicInteger attempts = new AtomicInteger();

        Map<String, RetryPolicy> retryPolicies = Map.of(
                "A", new RetryPolicy(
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

        Map<String, TaskAction> actions = Map.of(
                "A", () -> {
                    if (attempts.incrementAndGet() == 1) {
                        Thread.sleep(5_000);
                    }
                },
                "B", () -> {},
                "C", () -> {},
                "D", () -> {}
        );

        WorkflowRunner runner =
                createRunner(executor, scheduledExecutor);

        runner.run(
                execution,
                actions,
                Map.of(
                        "A", Duration.ofMillis(200)
                )
        ).join();

        assertEquals(2, attempts.get());

        assertEquals(
                TaskStatus.COMPLETED,
                execution.getTaskStatus("A")
        );

        assertEquals(
                TaskAttemptStatus.TIMED_OUT,
                execution.getExecution("A")
                        .getAttempts()
                        .get(0)
                        .getStatus()
        );

        assertEquals(
                TaskAttemptStatus.SUCCEEDED,
                execution.getExecution("A")
                        .getAttempts()
                        .get(1)
                        .getStatus()
        );

        assertEquals(
                WorkflowStatus.COMPLETED,
                execution.getStatus()
        );

    } finally {

        executor.shutdownNow();
        scheduledExecutor.shutdownNow();
    }
}

@Test
void shouldFailAfterAllTimedOutAttemptsAreExhausted() {

    ExecutorService executor =
            Executors.newFixedThreadPool(2);

    ScheduledExecutorService scheduledExecutor =
            Executors.newSingleThreadScheduledExecutor();

    try {

        AtomicInteger attempts = new AtomicInteger();

        Map<String, RetryPolicy> retryPolicies = Map.of(
                "A", new RetryPolicy(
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

        Map<String, TaskAction> actions = Map.of(
                "A", () -> {
                    attempts.incrementAndGet();
                    Thread.sleep(5_000);
                },
                "B", () -> {},
                "C", () -> {},
                "D", () -> {}
        );

        WorkflowRunner runner =
                createRunner(executor, scheduledExecutor);

        assertThrows(
                CompletionException.class,
                () -> runner.run(
                        execution,
                        actions,
                        Map.of(
                                "A", Duration.ofMillis(200)
                        )
                ).join()
        );

        assertEquals(2, attempts.get());

        assertEquals(
                TaskStatus.TIMED_OUT,
                execution.getTaskStatus("A")
        );

        assertEquals(
                TaskAttemptStatus.TIMED_OUT,
                execution.getExecution("A")
                        .getAttempts()
                        .get(0)
                        .getStatus()
        );

        assertEquals(
                TaskAttemptStatus.TIMED_OUT,
                execution.getExecution("A")
                        .getAttempts()
                        .get(1)
                        .getStatus()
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

        assertEquals(
                WorkflowStatus.FAILED,
                execution.getStatus()
        );

    } finally {

        executor.shutdownNow();
        scheduledExecutor.shutdownNow();
    }
}

@Test
void shouldRejectInvalidTaskTimeoutConfigurations() {

    ExecutorService executor =
            Executors.newFixedThreadPool(2);

    ScheduledExecutorService scheduledExecutor =
            Executors.newSingleThreadScheduledExecutor();

    try {

        WorkflowRunner runner =
                createRunner(executor, scheduledExecutor);

        WorkflowExecution execution =
                new WorkflowExecution(createWorkflow());

        Map<String, TaskAction> actions = createActions();

        assertThrows(
                IllegalArgumentException.class,
                () -> runner.run(
                        execution,
                        actions,
                        Map.of(
                                "UNKNOWN",
                                Duration.ofSeconds(1)
                        )
                )
        );

        assertThrows(
                IllegalArgumentException.class,
                () -> runner.run(
                        new WorkflowExecution(createWorkflow()),
                        actions,
                        Map.of(
                                "A",
                                Duration.ZERO
                        )
                )
        );

        assertThrows(
                IllegalArgumentException.class,
                () -> runner.run(
                        new WorkflowExecution(createWorkflow()),
                        actions,
                        Map.of(
                                "A",
                                Duration.ofMillis(-1)
                        )
                )
        );

    } finally {

        executor.shutdownNow();
        scheduledExecutor.shutdownNow();
    }
}

@Test
void shouldNotAllowStaleTimeoutToAffectNewAttempt() {

    TaskDefinition taskDefinition =
            new TaskDefinition("A", "Task A");

    RetryPolicy retryPolicy =
            new RetryPolicy(
                    2,
                    Duration.ofMillis(10),
                    Duration.ofMillis(10),
                    1
            );

    TaskExecution taskExecution =
            new TaskExecution(
                    taskDefinition,
                    retryPolicy
            );

    taskExecution.markReady();
    taskExecution.start();

    java.util.UUID firstAttemptId =
            taskExecution.getCurrentAttemptId();

    assertTrue(
            taskExecution.timeOut(
                    firstAttemptId,
                    "First attempt timed out"
            )
    );

    assertEquals(
            TaskStatus.RETRY_WAITING,
            taskExecution.getStatus()
    );

    taskExecution.prepareForRetry();
    taskExecution.start();

    java.util.UUID secondAttemptId =
            taskExecution.getCurrentAttemptId();

    assertFalse(
            firstAttemptId.equals(secondAttemptId)
    );

    assertFalse(
            taskExecution.timeOut(
                    firstAttemptId,
                    "Stale timeout callback"
            )
    );

    assertEquals(
            TaskStatus.RUNNING,
            taskExecution.getStatus()
    );

    assertEquals(
            secondAttemptId,
            taskExecution.getCurrentAttemptId()
    );
}

}
