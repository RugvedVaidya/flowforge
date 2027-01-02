
package com.flowforge.core.execution;

import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;

public final class TaskContext {

    private final UUID workflowExecutionId;
    private final UUID taskExecutionId;
    private final String taskId;

    private final Map<String, Object> inputs;
    private final Map<String, Object> outputs;

    private final Map<String, TaskResult> predecessorResults;

    public TaskContext(
            UUID workflowExecutionId,
            UUID taskExecutionId,
            String taskId,
            Map<String, Object> inputs
    ) {
        this(
                workflowExecutionId,
                taskExecutionId,
                taskId,
                inputs,
                Map.of()
        );
    }

    public TaskContext(
            UUID workflowExecutionId,
            UUID taskExecutionId,
            String taskId,
            Map<String, Object> inputs,
            Map<String, TaskResult> predecessorResults
    ) {

        this.workflowExecutionId = Objects.requireNonNull(
                workflowExecutionId,
                "Workflow execution ID cannot be null"
        );

        this.taskExecutionId = Objects.requireNonNull(
                taskExecutionId,
                "Task execution ID cannot be null"
        );

        this.taskId = Objects.requireNonNull(
                taskId,
                "Task ID cannot be null"
        );

        if (taskId.isBlank()) {
            throw new IllegalArgumentException(
                    "Task ID cannot be blank"
            );
        }

        Objects.requireNonNull(
                inputs,
                "Task inputs cannot be null"
        );

        Objects.requireNonNull(
                predecessorResults,
                "Predecessor results cannot be null"
        );

        Map<String, Object> inputCopy = new LinkedHashMap<>();

        for (Map.Entry<String, Object> entry : inputs.entrySet()) {

            String key = Objects.requireNonNull(
                    entry.getKey(),
                    "Input key cannot be null"
            );

            if (key.isBlank()) {
                throw new IllegalArgumentException(
                        "Input key cannot be blank"
                );
            }

            inputCopy.put(key, entry.getValue());
        }

        this.inputs = Collections.unmodifiableMap(inputCopy);

        Map<String, TaskResult> resultCopy = new LinkedHashMap<>();

        for (Map.Entry<String, TaskResult> entry :
                predecessorResults.entrySet()) {

            String predecessorId = Objects.requireNonNull(
                    entry.getKey(),
                    "Predecessor task ID cannot be null"
            );

            if (predecessorId.isBlank()) {
                throw new IllegalArgumentException(
                        "Predecessor task ID cannot be blank"
                );
            }

            TaskResult result = Objects.requireNonNull(
                    entry.getValue(),
                    "Predecessor result cannot be null: " + predecessorId
            );

            resultCopy.put(predecessorId, result);
        }

        this.predecessorResults = Collections.unmodifiableMap(
                resultCopy
        );

        this.outputs = new LinkedHashMap<>();
    }

    public UUID getWorkflowExecutionId() {
        return workflowExecutionId;
    }

    public UUID getTaskExecutionId() {
        return taskExecutionId;
    }

    public String getTaskId() {
        return taskId;
    }

    public Map<String, Object> getInputs() {
        return inputs;
    }

    public Object getInput(String key) {

        Objects.requireNonNull(
                key,
                "Input key cannot be null"
        );

        if (!inputs.containsKey(key)) {
            throw new IllegalArgumentException(
                    "Input does not exist: " + key
            );
        }

        return inputs.get(key);
    }

    public boolean hasInput(String key) {

        Objects.requireNonNull(
                key,
                "Input key cannot be null"
        );

        return inputs.containsKey(key);
    }

    public Map<String, TaskResult> getPredecessorResults() {
        return predecessorResults;
    }

    public TaskResult getPredecessorResult(String predecessorTaskId) {

        Objects.requireNonNull(
                predecessorTaskId,
                "Predecessor task ID cannot be null"
        );

        TaskResult result = predecessorResults.get(predecessorTaskId);

        if (result == null) {
            throw new IllegalArgumentException(
                    "Predecessor result does not exist: "
                            + predecessorTaskId
            );
        }

        return result;
    }

    public Object getPredecessorOutput(
            String predecessorTaskId,
            String outputName
    ) {

        TaskResult result = getPredecessorResult(predecessorTaskId);

        return result.getOutput(outputName);
    }

    public void setOutput(String key, Object value) {

        Objects.requireNonNull(
                key,
                "Output key cannot be null"
        );

        if (key.isBlank()) {
            throw new IllegalArgumentException(
                    "Output key cannot be blank"
            );
        }

        outputs.put(key, value);
    }

    public Object getOutput(String key) {

        Objects.requireNonNull(
                key,
                "Output key cannot be null"
        );

        if (!outputs.containsKey(key)) {
            throw new IllegalArgumentException(
                    "Output does not exist: " + key
            );
        }

        return outputs.get(key);
    }

    public boolean hasOutput(String key) {

        Objects.requireNonNull(
                key,
                "Output key cannot be null"
        );

        return outputs.containsKey(key);
    }

    public Map<String, Object> getOutputs() {
        return Collections.unmodifiableMap(
                new LinkedHashMap<>(outputs)
        );
    }

    public TaskResult createResult() {

        return new TaskResult(
                taskExecutionId,
                getOutputs()
        );
    }
}
