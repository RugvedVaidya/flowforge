
package com.flowforge.core.execution;

import com.flowforge.core.workflow.WorkflowDefinition;
import com.flowforge.core.workflow.WorkflowExecution;
import com.flowforge.core.workflow.WorkflowStatus;

import java.time.Duration;
import java.util.HashMap;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeoutException;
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
     * Runs a workflow without execution timeouts.
     *
     * Preserves the original API.
     */
    public CompletableFuture<Void> run(
            WorkflowExecution workflowExecution,
            Map<String, TaskAction> actions) {

        return run(
                workflowExecution,
                actions,
                Map.of()
        );
    }

    /**
     * Runs a workflow with optional per-task execution timeouts.
     *
     * Tasks absent from the timeout map have no timeout.
     */
    public CompletableFuture<Void> run(
            WorkflowExecution workflowExecution,
            Map<String, TaskAction> actions,
            Map<String, Duration> taskTimeouts) {

        Objects.requireNonNull(
                workflowExecution,
                "Workflow execution cannot be null"
        );

        Objects.requireNonNull(
                actions,
                "Task actions cannot be null"
        );

        Objects.requireNonNull(
                taskTimeouts,
                "Task timeouts cannot be null"
        );

        WorkflowDefinition definition =
                workflowExecution.getWorkflowDefinition();

        validateActions(definition, actions);
        validateTimeouts(definition, taskTimeouts);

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
                    taskTimeouts,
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
     * Cancels pending retries and interrupts active workers.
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
                                    + taskId
                                    + " was waiting for retry"
                    )
            );

            retries.remove(taskId, pendingRetry);
        }
    }

    /**
     * Recursively schedules task dependencies.
     */
    private CompletableFuture<Void> scheduleTask(
            String taskId,
            WorkflowDefinition definition,
            WorkflowExecution execution,
            Map<String, TaskAction> actions,
            Map<String, Duration> taskTimeouts,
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
                                        taskTimeouts,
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
                                        taskTimeouts.get(taskId),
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
            Duration timeout,
            ConcurrentMap<String, Thread> workers) {

        CompletableFuture<Void> executionFuture =
                CompletableFuture.runAsync(() -> {

                    execution.startTask(taskId);
                    
                    UUID attemptId = execution
                        .getExecution(taskId)
                        .getCurrentAttemptId();

                    Thread currentWorker =
                            Thread.currentThread();

                    workers.put(taskId, currentWorker);

                    ScheduledFuture<?> timeoutFuture = null;

                    try {

                        /*
                         * Schedule a timeout for this particular attempt.
                         */
                        if (timeout != null) {

                            timeoutFuture = retryScheduler.schedule(
                                    () -> {

                                        boolean timedOut =execution.timeoutTask(taskId, attemptId, "Task execution exceeded timeout of " + timeout);

                                        /*
                                         * Interrupt only if this timeout
                                         * successfully changed task state.
                                         */
                                        if (timedOut) {
                                            currentWorker.interrupt();
                                        }
                                    },
                                    timeout
                            );
                        }

                        /*
                         * Handle cancellation immediately after start.
                         */
                        if (execution.isTaskCancellationRequested(taskId)) {
                            currentWorker.interrupt();
                        }

                        action.execute();

                        TaskStatus currentStatus =
                                execution.getTaskStatus(taskId);

                        /*
                         * The action may have returned after its timeout.
                         * Never allow that late return to complete the task.
                         */
                        if (currentStatus == TaskStatus.RETRY_WAITING
                                || currentStatus == TaskStatus.TIMED_OUT) {

                            throw new TimeoutException(
                                    "Task execution timed out: " + taskId
                            );
                        }

                        if (currentStatus == TaskStatus.CANCELLED) {

                            throw new CancellationException(
                                    "Task was cancelled: " + taskId
                            );
                        }

                        if (execution.isTaskCancellationRequested(taskId)) {

                            execution.markTaskCancelled(taskId);

                        } else {

                            execution.completeTask(taskId);
                        }

                    } catch (Exception exception) {

                        boolean interrupted =
                                exception instanceof InterruptedException;

                        TaskStatus currentStatus =
                                execution.getTaskStatus(taskId);

                        if (execution.isTaskCancellationRequested(taskId)) {

                            execution.markTaskCancelled(taskId);

                        } else if (currentStatus == TaskStatus.RETRY_WAITING
                                || currentStatus == TaskStatus.TIMED_OUT
                                || currentStatus == TaskStatus.CANCELLED) {

                            /*
                             * Timeout or cancellation already changed
                             * the task state. Do not overwrite it.
                             */

                        } else {

                            String message = exception.getMessage();

                            if (message == null || message.isBlank()) {
                                message = exception.getClass()
                                        .getSimpleName();
                            }

                            execution.failTask(taskId, message);
                        }

                        if (interrupted) {
                            currentWorker.interrupt();
                        }

                        throw new CompletionException(exception);

                    } finally {

                        /*
                         * Cancel the timeout timer when the attempt ends.
                         */
                        if (timeoutFuture != null) {
                            timeoutFuture.cancel(false);
                        }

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
                        timeout,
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
     */
    private void scheduleRetry(
            String taskId,
            WorkflowExecution execution,
            TaskAction action,
            Duration timeout,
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

                        execution.prepareTaskRetry(taskId);

                        executeWithRetry(
                                taskId,
                                execution,
                                action,
                                timeout,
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
         * Handles cancellation during retry registration.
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
     * Checks whether any predecessor failed, timed out,
     * was skipped or was cancelled.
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
                    || predecessorStatus == TaskStatus.TIMED_OUT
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

    /**
     * Timeout configuration may be provided for only some tasks.
     * Every configured timeout must be strictly positive.
     */
    private void validateTimeouts(
            WorkflowDefinition definition,
            Map<String, Duration> taskTimeouts) {

        for (Map.Entry<String, Duration> entry :
                taskTimeouts.entrySet()) {

            String taskId = entry.getKey();
            Duration timeout = entry.getValue();

            if (taskId == null
                    || !definition.getTaskIds().contains(taskId)) {

                throw new IllegalArgumentException(
                        "Timeout references an unknown task: " + taskId
                );
            }

            Objects.requireNonNull(
                    timeout,
                    "Timeout cannot be null for task: " + taskId
            );

            if (timeout.isZero() || timeout.isNegative()) {

                throw new IllegalArgumentException(
                        "Task timeout must be positive: " + taskId
                );
            }
        }
    }

    private Throwable unwrap(Throwable throwable) {

        Throwable current = throwable;

        while (current instanceof CompletionException
                && current.getCause() != null) {

            current = current.getCause();
        }

        return current;
    }
}
