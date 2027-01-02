
package com.flowforge.core.execution;

import java.time.Instant;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;

public final class TaskResult {

    private final UUID taskExecutionId;
    private final Map<String, Object> outputs;
    private final Instant createdAt;

    public TaskResult(
            UUID taskExecutionId,
            Map<String, Object> outputs
    ) {
        this.taskExecutionId = Objects.requireNonNull(
                taskExecutionId,
                "Task execution ID cannot be null"
        );

        Objects.requireNonNull(
                outputs,
                "Task outputs cannot be null"
        );

        Map<String, Object> outputCopy = new LinkedHashMap<>();

        for (Map.Entry<String, Object> entry : outputs.entrySet()) {

            String key = Objects.requireNonNull(
                    entry.getKey(),
                    "Output key cannot be null"
            );

            if (key.isBlank()) {
                throw new IllegalArgumentException(
                        "Output key cannot be blank"
                );
            }

            outputCopy.put(key, entry.getValue());
        }

        this.outputs = Collections.unmodifiableMap(outputCopy);
        this.createdAt = Instant.now();
    }

    public UUID getTaskExecutionId() {
        return taskExecutionId;
    }

    public Map<String, Object> getOutputs() {
        return outputs;
    }

    public Object getOutput(String key) {

        Objects.requireNonNull(
                key,
                "Output key cannot be null"
        );

        return outputs.get(key);
    }

    public boolean hasOutput(String key) {

        Objects.requireNonNull(
                key,
                "Output key cannot be null"
        );

        return outputs.containsKey(key);
    }

    public Instant getCreatedAt() {
        return createdAt;
    }
}
