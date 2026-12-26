package com.flowforge.core.execution;

import com.flowforge.core.workflow.WorkflowDefinition;
import com.flowforge.core.workflow.WorkflowExecution;

import java.util.*;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ExecutorService;

public class WorkflowRunner {
    
    private final ExecutorService executorService;

    public WorkflowRunner(ExecutorService executorService) {
        this.executorService = Objects.requireNonNull(executorService, "executor service cannot be null");
    }

    public CompletableFuture<Void> run(WorkflowExecution workflowExecution, Map<String, TaskAction> actions) {

        Objects.requireNonNull(workflowExecution, "Workflow execution cannot be null");
        Objects.requireNonNull(actions, "Tasks actions cannot be null");

        WorkflowDefinition definition = workflowExecution.getWorkflowDefinition();
        validateActions(definition, actions);
        Map<String, CompletableFuture<Void>> futures = new HashMap<>();

        for(String taskId : definition.getTaskIds()) {
            scheduleTask(taskId, definition, workflowExecution, actions, futures);
        }

        CompletableFuture<?>[] allFutures = futures.values().toArray(new CompletableFuture<?>[0]);

        return CompletableFuture.allOf(allFutures);
    }

    private CompletableFuture<Void> scheduleTask(String taskId, WorkflowDefinition definition, WorkflowExecution execution, Map<String, TaskAction> actions, Map<String, CompletableFuture<Void>> futures) {

        if(futures.containsKey(taskId)) {
            return futures.get(taskId);
        }

        Set<String> predecessors = definition.getPredecessors(taskId);

        CompletableFuture<?>[] dependencyFutures = predecessors.stream().map(predecessorId -> scheduleTask(predecessorId, definition, execution, actions, futures)).toArray(CompletableFuture<?>[]::new);

        CompletableFuture<Void> taskFuture = CompletableFuture.allOf(dependencyFutures).thenRunAsync(() -> {
            execution.startTask(taskId);

            try {
                actions.get(taskId).execute();
            } catch (Exception exception) {

                if(exception instanceof InterruptedException) {
                    Thread.currentThread().interrupt();
                }

                String message = exception.getMessage();

                if(message == null || message.isBlank()) {
                    message = exception.getClass().getSimpleName();
                }

                execution.failTask(taskId, message);

                throw new CompletionException(exception);
            }

            execution.completeTask(taskId);
        }, executorService).whenComplete((result, throwable) -> {

            if(throwable != null && execution.getTaskStatus((taskId)) == TaskStatus.PENDING && hasUnsuccessfulPredecessor(taskId, definition, execution)) {
                execution.skipTasks(taskId);
            }
        });

        futures.put(taskId, taskFuture);

        return  taskFuture;
    }

    private boolean hasUnsuccessfulPredecessor(String taskId, WorkflowDefinition definition, WorkflowExecution execution) {

        for(String predecessorId : definition.getPredecessors(taskId)) {
            TaskStatus predecessorStatus = execution.getTaskStatus(predecessorId);

            if(predecessorStatus == TaskStatus.FAILED || predecessorStatus == TaskStatus.SKIPPED || predecessorStatus == TaskStatus.CANCELLED) {
                return true;
            }
        }

        return false;
    }

    private void validateActions(WorkflowDefinition definition, Map<String, TaskAction> actions) {
        
        if(!actions.keySet().equals(definition.getTaskIds())) {
            throw new IllegalArgumentException("task action ids must exactly match workflow task ids");
        }

        for(String taskId : definition.getTaskIds()) {
            Objects.requireNonNull(actions.get(taskId), "task action cannot be null : " + taskId);
        }
    }
}
