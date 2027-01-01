
package com.flowforge.core.execution;

import com.flowforge.core.workflow.WorkflowDefinition;
import com.flowforge.core.workflow.WorkflowExecution;
import com.flowforge.core.workflow.WorkflowStatus;

import java.time.Duration;
import java.util.HashMap;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Function;

public final class WorkflowRunner {

    private final ExecutorService executorService;
    private final RetryScheduler retryScheduler;

    /*
     * Tracks active worker threads separately for each workflow.
     */
    private final ConcurrentMap<
            WorkflowExecution,
            ConcurrentMap<String, Thread>
    > activeWorkers = new ConcurrentHashMap<>();

    /*
     * Tracks pending retries separately for each workflow.
     */
    private final ConcurrentMap<
            WorkflowExecution,
            ConcurrentMap<String, PendingRetry>
    > pendingRetries = new ConcurrentHashMap<>();

    /*
     * Stores both the scheduled timer and the future
     * representing completion of the retry operation.
     */
    private record PendingRetry(
            ScheduledFuture<?> scheduledFuture,
            CompletableFuture<Void> completion
    ) {}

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

    /**
     * Starts workflow execution.
     *
     * Validates all task actions before starting the workflow.
     * Returns a future representing completion of the entire workflow.
     */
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

        workflowExecution.beginExecution();

        ConcurrentMap<String, Thread> workers =
                new ConcurrentHashMap<>();

        activeWorkers.put(workflowExecution, workers);

        pendingRetries.put(
                workflowExecution,
                new ConcurrentHashMap<>()
        );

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
                .whenComplete((result, throwable) -> {

                    activeWorkers.remove(workflowExecution);
                    pendingRetries.remove(workflowExecution);
                });
    }

    /**
     * Requests workflow cancellation.
     *
     * 1. Updates workflow and task cancellation states.
     * 2. Cancels pending scheduled retries.
     * 3. Interrupts currently running worker threads.
     */
    public void cancel(WorkflowExecution workflowExecution) {

        Objects.requireNonNull(
                workflowExecution,
                "Workflow execution cannot be null"
        );

        workflowExecution.cancelWorkflow();

        cancelPendingRetries(workflowExecution);

        ConcurrentMap<String, Thread> workers =
                activeWorkers.get(workflowExecution);

        if (workers == null) {
            return;
        }

        for (Thread worker : workers.values()) {
            worker.interrupt();
        }
    }

    /**
     * Cancels every pending retry belonging to a workflow.
     */
    private void cancelPendingRetries(
            WorkflowExecution workflowExecution) {

        ConcurrentMap<String, PendingRetry> retries =
                pendingRetries.get(workflowExecution);

        if (retries == null) {
            return;
        }

        for (Map.Entry<String, PendingRetry> entry :
                retries.entrySet()) {

            String taskId = entry.getKey();

            PendingRetry pendingRetry = entry.getValue();

            pendingRetry.scheduledFuture().cancel(false);

            pendingRetry.completion().completeExceptionally(
                    new CancellationException(
                            "Workflow cancelled while task "
                                    + taskId + " was waiting for retry"
                    )
            );

            retries.remove(taskId, pendingRetry);
        }
    }

    /**
     * Recursively schedules task dependencies.
     *
     * Each task is scheduled only once.
     */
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

    /**
     * Executes a task and manages its retry lifecycle.
     */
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
                         * Handles cancellation occurring immediately
                         * after the task starts.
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

        /*
         * Handles task success, failure and retry scheduling.
         */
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

                scheduleRetry(
                        taskId,
                        execution,
                        action,
                        delay,
                        workers,
                        retryFuture
                );

                return retryFuture;
            }

            return CompletableFuture.<Void>failedFuture(cause);

        }).thenCompose(Function.identity());
    }

    /**
     * Schedules a retry and registers its cancellation handle.
     *
     * The retry is prevented from starting if workflow cancellation
     * has already been requested.
     */
    private void scheduleRetry(
            String taskId,
            WorkflowExecution execution,
            TaskAction action,
            Duration delay,
            ConcurrentMap<String, Thread> workers,
            CompletableFuture<Void> retryFuture) {

        ConcurrentMap<String, PendingRetry> retries =
                pendingRetries.computeIfAbsent(
                        execution,
                        ignored -> new ConcurrentHashMap<>()
                );

        AtomicReference<PendingRetry> pendingReference =
                new AtomicReference<>();

        ScheduledFuture<?> scheduledFuture =
                retryScheduler.schedule(() -> {

                    PendingRetry pending = pendingReference.get();

                    if (pending != null) {
                        retries.remove(taskId, pending);
                    }

                    try {

                        WorkflowStatus status = execution.getStatus();

                        if (status == WorkflowStatus.CANCELLING
                                || status == WorkflowStatus.CANCELLED) {

                            throw new CancellationException(
                                    "Workflow was cancelled before retry"
                            );
                        }

                        /*
                         * WorkflowExecution also checks its cancellation
                         * state when preparing the next attempt.
                         */
                        execution.prepareTaskRetry(taskId);

                        executeWithRetry(
                                taskId,
                                execution,
                                action,
                                workers
                        ).whenComplete((result, error) -> {

                            if (error == null) {

                                retryFuture.complete(null);

                            } else {

                                retryFuture.completeExceptionally(
                                        unwrap(error)
                                );
                            }
                        });

                    } catch (Exception exception) {

                        retryFuture.completeExceptionally(exception);

                    } finally {

                        /*
                         * Also removes the handle if the scheduled
                         * callback started before registration finished.
                         */
                        PendingRetry current = pendingReference.get();

                        if (current != null) {
                            retries.remove(taskId, current);
                        }
                    }

                }, delay);

        PendingRetry pendingRetry =
                new PendingRetry(scheduledFuture, retryFuture);

        pendingReference.set(pendingRetry);

        retries.put(taskId, pendingRetry);

        /*
         * Handles cancellation that occurred while the retry
         * was being registered.
         */
        WorkflowStatus status = execution.getStatus();

        if (status == WorkflowStatus.CANCELLING
                || status == WorkflowStatus.CANCELLED) {

            scheduledFuture.cancel(false);

            retries.remove(taskId, pendingRetry);

            retryFuture.completeExceptionally(
                    new CancellationException(
                            "Workflow was cancelled before retry"
                    )
            );

        } else if (scheduledFuture.isDone()) {

            retries.remove(taskId, pendingRetry);
        }
    }

    /**
     * Removes CompletionException wrappers.
     */
    private Throwable unwrap(Throwable throwable) {

        Throwable current = throwable;

        while (current instanceof CompletionException
                && current.getCause() != null) {

            current = current.getCause();
        }

        return current;
    }

    /**
     * Checks whether any predecessor failed, was skipped or cancelled.
     */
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

    /**
     * Validates that every workflow task has exactly one action.
     */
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
