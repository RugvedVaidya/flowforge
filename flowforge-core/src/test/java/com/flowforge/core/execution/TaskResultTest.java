
package com.flowforge.core.execution;

import static org.junit.jupiter.api.Assertions.*;

import java.util.LinkedHashMap;
import java.util.Map;
import java.util.UUID;

import org.junit.jupiter.api.Test;

class TaskResultTest {

    @Test
    void shouldCreateTaskResult() {

        UUID executionId = UUID.randomUUID();

        TaskResult result = new TaskResult(
                executionId,
                Map.of("count", 100)
        );

        assertEquals(executionId, result.getTaskExecutionId());
        assertEquals(100, result.getOutput("count"));
        assertTrue(result.hasOutput("count"));
        assertNotNull(result.getCreatedAt());
    }

    @Test
    void shouldStoreMultipleOutputs() {

        Map<String, Object> outputs = new LinkedHashMap<>();

        outputs.put("count", 100);
        outputs.put("status", "SUCCESS");

        TaskResult result = new TaskResult(
                UUID.randomUUID(),
                outputs
        );

        assertEquals(2, result.getOutputs().size());
        assertEquals(100, result.getOutput("count"));
        assertEquals("SUCCESS", result.getOutput("status"));
    }

    @Test
    void shouldReturnFalseForMissingOutput() {

        TaskResult result = new TaskResult(
                UUID.randomUUID(),
                Map.of()
        );

        assertFalse(result.hasOutput("missing"));
        assertNull(result.getOutput("missing"));
    }

    @Test
    void shouldRejectNullExecutionId() {

        assertThrows(
                NullPointerException.class,
                () -> new TaskResult(null, Map.of())
        );
    }

    @Test
    void shouldRejectNullOutputs() {

        assertThrows(
                NullPointerException.class,
                () -> new TaskResult(UUID.randomUUID(), null)
        );
    }

    @Test
    void shouldRejectBlankOutputKey() {

        assertThrows(
                IllegalArgumentException.class,
                () -> new TaskResult(
                        UUID.randomUUID(),
                        Map.of(" ", "value")
                )
        );
    }

    @Test
    void shouldReturnImmutableOutputs() {

        TaskResult result = new TaskResult(
                UUID.randomUUID(),
                Map.of("count", 100)
        );

        assertThrows(
                UnsupportedOperationException.class,
                () -> result.getOutputs().put("newKey", 200)
        );
    }

    @Test
    void shouldPreserveOriginalOutputsWhenSourceMapChanges() {

        Map<String, Object> outputs = new LinkedHashMap<>();
        outputs.put("count", 100);

        TaskResult result = new TaskResult(
                UUID.randomUUID(),
                outputs
        );

        outputs.put("count", 200);

        assertEquals(100, result.getOutput("count"));
    }
}
