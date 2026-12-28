
package com.flowforge.core.execution;

import com.flowforge.core.workflow.WorkflowDefinition;
import com.flowforge.core.workflow.WorkflowExecution;

import java.time.Duration;
import java.util.HashMap;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.ExecutorService;
import java.util.function.Function;

public final class WorkflowRunner {

    private final ExecutorService executorService;
    private final RetryScheduler retryScheduler;

    /*
     * Tracks active worker threads separately for each workflow execution.
     */
    private final ConcurrentMap<
            WorkflowExecution,
            ConcurrentMap<String, Thread>
    > activeWorkers = new ConcurrentHashMap<>();

    public WorkflowRunner(
            ExecutorService executorService,
            RetryScheduler retryScheduler) {

        this.executorService = Objects.requireNonNull(
                executorService,
                "Executor service cannot be null"
        );

        this.retryScheduler = Objects.requireNonNull(
                retryScheduler,
                "Retry scheduler cannot be null"
        );
    }

    public CompletableFuture<Void> run(
            WorkflowExecution workflowExecution,
            Map<String, TaskAction> actions) {

        Objects.requireNonNull(
                workflowExecution,
                "Workflow execution cannot be null"
        );

        Objects.requireNonNull(
                actions,
                "Task actions cannot be null"
        );

        WorkflowDefinition definition =
                workflowExecution.getWorkflowDefinition();

        // Validate before changing the workflow lifecycle.
        validateActions(definition, actions);

        workflowExecution.beginExecution();

        ConcurrentMap<String, Thread> workers =
                new ConcurrentHashMap<>();

        activeWorkers.put(workflowExecution, workers);

        Map<String, CompletableFuture<Void>> futures =
                new HashMap<>();

        for (String taskId : definition.getTaskIds()) {

            scheduleTask(
                    taskId,
                    definition,
                    workflowExecution,
                    actions,
                    futures,
                    workers
            );
        }

        CompletableFuture<?>[] allFutures =
                futures.values().toArray(
                        new CompletableFuture<?>[0]
                );

        return CompletableFuture.allOf(allFutures)
                .whenComplete((result, throwable) ->
                        activeWorkers.remove(workflowExecution)
                );
    }

    /**
     * Requests workflow cancellation and interrupts active workers.
     */
    public void cancel(WorkflowExecution workflowExecution) {

        Objects.requireNonNull(
                workflowExecution,
                "Workflow execution cannot be null"
        );

        // Updates workflow and task cancellation state.
        workflowExecution.cancelWorkflow();

        ConcurrentMap<String, Thread> workers =
                activeWorkers.get(workflowExecution);

        if (workers == null) {
            return;
        }

        for (Thread worker : workers.values()) {
            worker.interrupt();
        }
    }

    private CompletableFuture<Void> scheduleTask(
            String taskId,
            WorkflowDefinition definition,
            WorkflowExecution execution,
            Map<String, TaskAction> actions,
            Map<String, CompletableFuture<Void>> futures,
            ConcurrentMap<String, Thread> workers) {

        if (futures.containsKey(taskId)) {
            return futures.get(taskId);
        }

        Set<String> predecessors =
                definition.getPredecessors(taskId);

        CompletableFuture<?>[] dependencyFutures =
                predecessors.stream()
                        .map(predecessorId ->
                                scheduleTask(
                                        predecessorId,
                                        definition,
                                        execution,
                                        actions,
                                        futures,
                                        workers
                                )
                        )
                        .toArray(CompletableFuture<?>[]::new);

        CompletableFuture<Void> taskFuture =
                CompletableFuture.allOf(dependencyFutures)
                        .thenCompose(ignored ->
                                executeWithRetry(
                                        taskId,
                                        execution,
                                        actions.get(taskId),
                                        workers
                                )
                        )
                        .whenComplete((result, throwable) -> {

                            if (throwable != null
                                    && execution.getTaskStatus(taskId)
                                            == TaskStatus.PENDING
                                    && hasUnsuccessfulPredecessor(
                                            taskId,
                                            definition,
                                            execution
                                    )) {

                                execution.skipTasks(taskId);
                            }
                        });

        futures.put(taskId, taskFuture);

        return taskFuture;
    }

    private CompletableFuture<Void> executeWithRetry(
            String taskId,
            WorkflowExecution execution,
            TaskAction action,
            ConcurrentMap<String, Thread> workers) {

        CompletableFuture<Void> executionFuture =
                CompletableFuture.runAsync(() -> {

                    execution.startTask(taskId);

                    Thread currentWorker =
                            Thread.currentThread();

                    workers.put(taskId, currentWorker);

                    try {
                        /*
                         * Cancellation may have been requested
                         * immediately after the task started.
                         */
                        if (execution.isTaskCancellationRequested(taskId)) {
                            currentWorker.interrupt();
                        }

                        action.execute();

                        if (execution.isTaskCancellationRequested(taskId)) {
                            execution.markTaskCancelled(taskId);
                        } else {
                            execution.completeTask(taskId);
                        }

                    } catch (Exception exception) {

                        boolean interrupted =
                                exception instanceof InterruptedException;

                        if (execution.isTaskCancellationRequested(taskId)) {

                            execution.markTaskCancelled(taskId);

                        } else {

                            String message = exception.getMessage();

                            if (message == null || message.isBlank()) {
                                message = exception.getClass()
                                        .getSimpleName();
                            }

                            execution.failTask(taskId, message);

                            throw new CompletionException(exception);
                        }

                        if (interrupted) {
                            currentWorker.interrupt();
                        }

                    } finally {
                        workers.remove(taskId, currentWorker);
                    }

                }, executorService);

        return executionFuture.handle((result, throwable) -> {

            if (throwable == null) {
                return CompletableFuture.<Void>completedFuture(null);
            }

            Throwable cause = unwrap(throwable);

            if (execution.getTaskStatus(taskId)
                    == TaskStatus.RETRY_WAITING) {

                Duration delay =
                        execution.getTaskRetryDelay(taskId);

                CompletableFuture<Void> retryFuture =
                        new CompletableFuture<>();

                retryScheduler.schedule(() -> {

                    try {
                        execution.prepareTaskRetry(taskId);

                        executeWithRetry(
                                taskId,
                                execution,
                                action,
                                workers
                        ).whenComplete((retryResult, retryError) -> {

                            if (retryError == null) {
                                retryFuture.complete(null);
                            } else {
                                retryFuture.completeExceptionally(
                                        unwrap(retryError)
                                );
                            }
                        });

                    } catch (Exception retryException) {
                        retryFuture.completeExceptionally(
                                retryException
                        );
                    }

                }, delay);

                return retryFuture;
            }

            return CompletableFuture.<Void>failedFuture(cause);

        }).thenCompose(Function.identity());
    }

    private Throwable unwrap(Throwable throwable) {

        Throwable current = throwable;

        while (current instanceof CompletionException
                && current.getCause() != null) {

            current = current.getCause();
        }

        return current;
    }

    private boolean hasUnsuccessfulPredecessor(
            String taskId,
            WorkflowDefinition definition,
            WorkflowExecution execution) {

        for (String predecessorId :
                definition.getPredecessors(taskId)) {

            TaskStatus predecessorStatus =
                    execution.getTaskStatus(predecessorId);

            if (predecessorStatus == TaskStatus.FAILED
                    || predecessorStatus == TaskStatus.SKIPPED
                    || predecessorStatus == TaskStatus.CANCELLED) {

                return true;
            }
        }

        return false;
    }

    private void validateActions(
            WorkflowDefinition definition,
            Map<String, TaskAction> actions) {

        if (!actions.keySet().equals(definition.getTaskIds())) {

            throw new IllegalArgumentException(
                    "Task action IDs must exactly match workflow task IDs"
            );
        }

        for (String taskId : definition.getTaskIds()) {

            Objects.requireNonNull(
                    actions.get(taskId),
                    "Task action cannot be null: " + taskId
            );
        }
    }
}
