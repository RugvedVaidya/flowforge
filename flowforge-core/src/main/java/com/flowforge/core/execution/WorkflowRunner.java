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
import java.util.concurrent.ExecutorService;
import java.util.function.Function;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;

public final class WorkflowRunner {

    private final ExecutorService executorService;
    private final RetryScheduler retryScheduler;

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

        validateActions(definition, actions);

        Map<String, CompletableFuture<Void>> futures =
                new HashMap<>();

        for (String taskId : definition.getTaskIds()) {

            scheduleTask(
                    taskId,
                    definition,
                    workflowExecution,
                    actions,
                    futures
            );
        }

        CompletableFuture<?>[] allFutures =
                futures.values().toArray(new CompletableFuture<?>[0]);

        return CompletableFuture.allOf(allFutures);
    }

    private CompletableFuture<Void> scheduleTask(
            String taskId,
            WorkflowDefinition definition,
            WorkflowExecution execution,
            Map<String, TaskAction> actions,
            Map<String, CompletableFuture<Void>> futures) {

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
                                        futures
                                )
                        )
                        .toArray(CompletableFuture<?>[]::new);

        CompletableFuture<Void> taskFuture =
                CompletableFuture.allOf(dependencyFutures)
                        .thenCompose(ignored ->
                                executeWithRetry(
                                        taskId,
                                        execution,
                                        actions.get(taskId)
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
            TaskAction action) {

        CompletableFuture<Void> executionFuture =
                CompletableFuture.runAsync(() -> {

                    execution.startTask(taskId);

                    try {
                        action.execute();

                        execution.completeTask(taskId);

                    } catch (Exception exception) {

                        if (exception instanceof InterruptedException) {
                            Thread.currentThread().interrupt();
                        }

                        String message = exception.getMessage();

                        if (message == null || message.isBlank()) {
                            message = exception.getClass().getSimpleName();
                        }

                        execution.failTask(taskId, message);

                        throw new CompletionException(exception);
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
                                action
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
                        retryFuture.completeExceptionally(retryException);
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