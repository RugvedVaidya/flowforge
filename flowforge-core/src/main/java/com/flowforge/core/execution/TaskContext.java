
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

    public TaskContext(
            UUID workflowExecutionId,
            UUID taskExecutionId,
            String taskId,
            Map<String, Object> inputs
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

        this.inputs = Collections.unmodifiableMap(
                new LinkedHashMap<>(inputs)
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
