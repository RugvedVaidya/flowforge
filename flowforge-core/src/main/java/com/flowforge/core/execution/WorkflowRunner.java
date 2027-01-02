
package com.flowforge.core.execution;

import com.flowforge.core.workflow.WorkflowDefinition;
import com.flowforge.core.workflow.WorkflowExecution;
import com.flowforge.core.workflow.WorkflowExecutionSnapshot;
import com.flowforge.core.workflow.WorkflowStatus;

import java.time.Duration;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashMap;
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
    private final WorkflowExecutionRepository repository;

    private final ConcurrentMap<
            WorkflowExecution,
            ConcurrentMap<String, Thread>
    > activeWorkers = new ConcurrentHashMap<>();

    private final ConcurrentMap<
            WorkflowExecution,
            ConcurrentMap<String, PendingRetry>
    > pendingRetries = new ConcurrentHashMap<>();

    private record PendingRetry(
            ScheduledFuture<?> scheduledFuture,
            CompletableFuture<Void> completion
    ) {}

    @FunctionalInterface
    private interface TaskInvoker {
        void execute(TaskContext context) throws Exception;
    }

    public WorkflowRunner(
            ExecutorService executorService,
            RetryScheduler retryScheduler) {

        this(
                executorService,
                retryScheduler,
                new InMemoryWorkflowExecutionRepository()
        );
    }

    public WorkflowRunner(
            ExecutorService executorService,
            RetryScheduler retryScheduler,
            WorkflowExecutionRepository repository) {

        this.executorService = Objects.requireNonNull(
                executorService,
                "Executor service cannot be null"
        );

        this.retryScheduler = Objects.requireNonNull(
                retryScheduler,
                "Retry scheduler cannot be null"
        );

        this.repository = Objects.requireNonNull(
                repository,
                "Workflow execution repository cannot be null"
        );
    }

    // ---------------------------------------------------------
    // LEGACY EXECUTION API
    // ---------------------------------------------------------

    public CompletableFuture<Void> run(
            WorkflowExecution workflowExecution,
            Map<String, TaskAction> actions) {

        return run(workflowExecution, actions, Map.of());
    }

    public CompletableFuture<Void> run(
            WorkflowExecution workflowExecution,
            Map<String, TaskAction> actions,
            Map<String, Duration> taskTimeouts) {

        Objects.requireNonNull(
                actions,
                "Task actions cannot be null"
        );

        Map<String, TaskInvoker> invokers = new HashMap<>();

        actions.forEach((taskId, action) -> {

            Objects.requireNonNull(
                    action,
                    "Task action cannot be null: " + taskId
            );

            invokers.put(
                    taskId,
                    context -> action.execute()
            );
        });

        return runInternal(
                workflowExecution,
                invokers,
                Map.of(),
                taskTimeouts,
                false
        );
    }

    // ---------------------------------------------------------
    // CONTEXT-AWARE EXECUTION API
    // ---------------------------------------------------------

    public CompletableFuture<Void> runWithContext(
            WorkflowExecution workflowExecution,
            Map<String, ContextTaskAction> actions) {

        return runWithContext(
                workflowExecution,
                actions,
                Map.of(),
                Map.of()
        );
    }

    public CompletableFuture<Void> runWithContext(
            WorkflowExecution workflowExecution,
            Map<String, ContextTaskAction> actions,
            Map<String, Duration> taskTimeouts) {

        return runWithContext(
                workflowExecution,
                actions,
                Map.of(),
                taskTimeouts
        );
    }

    /**
     * Runs a workflow with initial workflow inputs.
     */
    public CompletableFuture<Void> runWithInputs(
            WorkflowExecution workflowExecution,
            Map<String, ContextTaskAction> actions,
            Map<String, Object> workflowInputs) {

        return runWithInputs(
                workflowExecution,
                actions,
                workflowInputs,
                Map.of()
        );
    }

    /**
     * Runs a workflow with initial inputs and task timeouts.
     */
    public CompletableFuture<Void> runWithInputs(
            WorkflowExecution workflowExecution,
            Map<String, ContextTaskAction> actions,
            Map<String, Object> workflowInputs,
            Map<String, Duration> taskTimeouts) {

        Objects.requireNonNull(
                actions,
                "Context task actions cannot be null"
        );

        Objects.requireNonNull(
                workflowInputs,
                "Workflow inputs cannot be null"
        );

        Map<String, TaskInvoker> invokers = new HashMap<>();

        actions.forEach((taskId, action) -> {

            Objects.requireNonNull(
                    action,
                    "Context task action cannot be null: " + taskId
            );

            invokers.put(taskId, action::execute);
        });

        /*
         * Create an immutable snapshot.
         * Changes to the caller's original map will not
         * affect this workflow execution.
         */
        Map<String, Object> inputSnapshot =
                Collections.unmodifiableMap(
                        new LinkedHashMap<>(workflowInputs)
                );

        validateWorkflowInputs(inputSnapshot);

        return runInternal(
                workflowExecution,
                invokers,
                inputSnapshot,
                taskTimeouts,
                true
        );
    }

    /**
     * Backward-compatible context API with workflow inputs.
     */
    public CompletableFuture<Void> runWithContext(
            WorkflowExecution workflowExecution,
            Map<String, ContextTaskAction> actions,
            Map<String, Object> workflowInputs,
            Map<String, Duration> taskTimeouts) {

        return runWithInputs(
                workflowExecution,
                actions,
                workflowInputs,
                taskTimeouts
        );
    }

    // ---------------------------------------------------------
    // COMMON WORKFLOW EXECUTION
    // ---------------------------------------------------------

    private CompletableFuture<Void> runInternal(
            WorkflowExecution workflowExecution,
            Map<String, TaskInvoker> actions,
            Map<String, Object> workflowInputs,
            Map<String, Duration> taskTimeouts,
            boolean publishResults) {

        Objects.requireNonNull(
                workflowExecution,
                "Workflow execution cannot be null"
        );

        Objects.requireNonNull(
                actions,
                "Task actions cannot be null"
        );

        Objects.requireNonNull(
                workflowInputs,
                "Workflow inputs cannot be null"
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
        persist(workflowExecution);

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
                    workflowInputs,
                    taskTimeouts,
                    futures,
                    workers,
                    publishResults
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

    // ---------------------------------------------------------
    // CANCELLATION
    // ---------------------------------------------------------

    public void cancel(WorkflowExecution workflowExecution) {

        Objects.requireNonNull(
                workflowExecution,
                "Workflow execution cannot be null"
        );

        workflowExecution.cancelWorkflow();
        persist(workflowExecution);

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

    // ---------------------------------------------------------
    // DAG SCHEDULING
    // ---------------------------------------------------------

    private CompletableFuture<Void> scheduleTask(
            String taskId,
            WorkflowDefinition definition,
            WorkflowExecution execution,
            Map<String, TaskInvoker> actions,
            Map<String, Object> workflowInputs,
            Map<String, Duration> taskTimeouts,
            Map<String, CompletableFuture<Void>> futures,
            ConcurrentMap<String, Thread> workers,
            boolean publishResults) {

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
                                        workflowInputs,
                                        taskTimeouts,
                                        futures,
                                        workers,
                                        publishResults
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
                                        workflowInputs,
                                        taskTimeouts.get(taskId),
                                        workers,
                                        publishResults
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
                                persist(execution);
                            }
                        });

        futures.put(taskId, taskFuture);

        return taskFuture;
    }

    // ---------------------------------------------------------
    // TASK EXECUTION AND RETRIES
    // ---------------------------------------------------------

    private CompletableFuture<Void> executeWithRetry(
            String taskId,
            WorkflowExecution execution,
            TaskInvoker action,
            Map<String, Object> workflowInputs,
            Duration timeout,
            ConcurrentMap<String, Thread> workers,
            boolean publishResults) {

        CompletableFuture<Void> executionFuture =
                CompletableFuture.runAsync(() -> {

                    execution.startTask(taskId);
                    persist(execution);

                    TaskExecution taskExecution =
                            execution.getExecution(taskId);

                    UUID attemptId =
                            taskExecution.getCurrentAttemptId();

                    Thread currentWorker =
                            Thread.currentThread();

                    workers.put(taskId, currentWorker);

                    ScheduledFuture<?> timeoutFuture = null;

                    try {

                        /*
                         * A fresh context is created for every attempt.
                         * Workflow inputs are shared as an immutable
                         * snapshot. Attempt outputs are not reused.
                         */
                        TaskContext context = new TaskContext(
                                execution.getId(),
                                taskExecution.getId(),
                                taskId,
                                workflowInputs,
                                publishResults
                                        ? execution.getPredecessorResults(taskId)
                                        : Map.of()
                        );

                        if (timeout != null) {

                            timeoutFuture = retryScheduler.schedule(
                                    () -> {

                                        boolean timedOut =
                                                execution.timeoutTask(
                                                        taskId,
                                                        attemptId,
                                                        "Task execution exceeded timeout of "
                                                                + timeout
                                                );

                                        if (timedOut) {
                                            persist(execution);
                                            currentWorker.interrupt();
                                        }
                                    },
                                    timeout
                            );
                        }

                        if (execution.isTaskCancellationRequested(taskId)) {
                            currentWorker.interrupt();
                        }

                        action.execute(context);

                        TaskStatus currentStatus =
                                execution.getTaskStatus(taskId);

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

                        } else if (publishResults) {

                            execution.completeTask(
                                    taskId,
                                    context.createResult(),
                                    attemptId
                            );
                            persist(execution);

                        } else {

                            execution.completeTask(taskId);
                            persist(execution);
                        }

                    } catch (Exception exception) {

                        boolean interrupted =
                                exception instanceof InterruptedException;

                        TaskStatus currentStatus =
                                execution.getTaskStatus(taskId);

                        if (execution.isTaskCancellationRequested(taskId)) {

                            execution.markTaskCancelled(taskId);
                            persist(execution);

                        } else if (currentStatus == TaskStatus.RETRY_WAITING
                                || currentStatus == TaskStatus.TIMED_OUT
                                || currentStatus == TaskStatus.CANCELLED) {

                            // Preserve timeout/retry/cancellation state.

                        } else {

                            String message = exception.getMessage();

                            if (message == null || message.isBlank()) {
                                message = exception.getClass()
                                        .getSimpleName();
                            }

                            execution.failTask(taskId, message);
                            persist(execution);
                        }

                        if (interrupted) {
                            currentWorker.interrupt();
                        }

                        throw new CompletionException(exception);

                    } finally {

                        if (timeoutFuture != null) {
                            timeoutFuture.cancel(false);
                        }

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

                scheduleRetry(
                        taskId,
                        execution,
                        action,
                        workflowInputs,
                        timeout,
                        delay,
                        workers,
                        retryFuture,
                        publishResults
                );

                return retryFuture;
            }

            return CompletableFuture.<Void>failedFuture(cause);

        }).thenCompose(Function.identity());
    }

    // ---------------------------------------------------------
    // RETRY SCHEDULING
    // ---------------------------------------------------------

    private void scheduleRetry(
            String taskId,
            WorkflowExecution execution,
            TaskInvoker action,
            Map<String, Object> workflowInputs,
            Duration timeout,
            Duration delay,
            ConcurrentMap<String, Thread> workers,
            CompletableFuture<Void> retryFuture,
            boolean publishResults) {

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
                        persist(execution);

                        executeWithRetry(
                                taskId,
                                execution,
                                action,
                                workflowInputs,
                                timeout,
                                workers,
                                publishResults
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

    // ---------------------------------------------------------
    // FAILURE PROPAGATION
    // ---------------------------------------------------------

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

    // ---------------------------------------------------------
    // VALIDATION
    // ---------------------------------------------------------

    private void validateActions(
            WorkflowDefinition definition,
            Map<String, TaskInvoker> actions) {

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

    private void validateWorkflowInputs(
            Map<String, Object> workflowInputs) {

        for (Map.Entry<String, Object> entry :
                workflowInputs.entrySet()) {

            String key = entry.getKey();

            if (key == null || key.isBlank()) {

                throw new IllegalArgumentException(
                        "Workflow input keys cannot be null or blank"
                );
            }
        }
    }

    // ---------------------------------------------------------
    // EXCEPTION HANDLING
    // ---------------------------------------------------------

    private Throwable unwrap(Throwable throwable) {

        Throwable current = throwable;

        while (current instanceof CompletionException
                && current.getCause() != null) {

            current = current.getCause();
        }

        return current;
    }

    private void persist(WorkflowExecution execution) {
        repository.save(WorkflowExecutionSnapshot.from(execution));
    }
}
