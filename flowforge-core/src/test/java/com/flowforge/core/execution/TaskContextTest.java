
package com.flowforge.core.execution;

import static org.junit.jupiter.api.Assertions.*;

import java.util.LinkedHashMap;
import java.util.Map;
import java.util.UUID;

import org.junit.jupiter.api.Test;

class TaskContextTest {

    private TaskContext createContext() {

        Map<String, Object> inputs = new LinkedHashMap<>();

        inputs.put("customerCount", 100);
        inputs.put("source", "database");

        return new TaskContext(
                UUID.randomUUID(),
                UUID.randomUUID(),
                "process-customers",
                inputs
        );
    }

    @Test
    void shouldCreateTaskContext() {

        TaskContext context = createContext();

        assertNotNull(context.getWorkflowExecutionId());
        assertNotNull(context.getTaskExecutionId());

        assertEquals(
                "process-customers",
                context.getTaskId()
        );
    }

    @Test
    void shouldReadInputs() {

        TaskContext context = createContext();

        assertEquals(100, context.getInput("customerCount"));
        assertEquals("database", context.getInput("source"));
    }

    @Test
    void shouldCheckInputExistence() {

        TaskContext context = createContext();

        assertTrue(context.hasInput("customerCount"));
        assertFalse(context.hasInput("missing"));
    }

    @Test
    void shouldRejectMissingInput() {

        TaskContext context = createContext();

        assertThrows(
                IllegalArgumentException.class,
                () -> context.getInput("missing")
        );
    }

    @Test
    void shouldSetAndReadOutputs() {

        TaskContext context = createContext();

        context.setOutput("processedCount", 95);

        assertEquals(95, context.getOutput("processedCount"));
        assertTrue(context.hasOutput("processedCount"));
    }

    @Test
    void shouldAllowNullOutputValues() {

        TaskContext context = createContext();

        context.setOutput("optionalValue", null);

        assertTrue(context.hasOutput("optionalValue"));
        assertNull(context.getOutput("optionalValue"));
    }

    @Test
    void shouldRejectMissingOutput() {

        TaskContext context = createContext();

        assertThrows(
                IllegalArgumentException.class,
                () -> context.getOutput("missing")
        );
    }

    @Test
    void shouldRejectBlankOutputKey() {

        TaskContext context = createContext();

        assertThrows(
                IllegalArgumentException.class,
                () -> context.setOutput(" ", 100)
        );
    }

    @Test
    void shouldReturnImmutableInputs() {

        TaskContext context = createContext();

        assertThrows(
                UnsupportedOperationException.class,
                () -> context.getInputs().put("newInput", 100)
        );
    }

    @Test
    void shouldReturnImmutableOutputSnapshot() {

        TaskContext context = createContext();

        context.setOutput("count", 100);

        Map<String, Object> outputs = context.getOutputs();

        assertThrows(
                UnsupportedOperationException.class,
                () -> outputs.put("anotherCount", 200)
        );

        context.setOutput("count", 200);

        assertEquals(100, outputs.get("count"));
        assertEquals(200, context.getOutput("count"));
    }

    @Test
    void shouldCreateTaskResultFromOutputs() {

        TaskContext context = createContext();

        context.setOutput("processedCount", 95);
        context.setOutput("status", "SUCCESS");

        TaskResult result = context.createResult();

        assertEquals(
                context.getTaskExecutionId(),
                result.getTaskExecutionId()
        );

        assertEquals(95, result.getOutput("processedCount"));
        assertEquals("SUCCESS", result.getOutput("status"));
    }

    @Test
    void shouldRejectNullWorkflowExecutionId() {

        assertThrows(
                NullPointerException.class,
                () -> new TaskContext(
                        null,
                        UUID.randomUUID(),
                        "task-1",
                        Map.of()
                )
        );
    }

    @Test
    void shouldRejectNullTaskExecutionId() {

        assertThrows(
                NullPointerException.class,
                () -> new TaskContext(
                        UUID.randomUUID(),
                        null,
                        "task-1",
                        Map.of()
                )
        );
    }

    @Test
    void shouldRejectNullTaskId() {

        assertThrows(
                NullPointerException.class,
                () -> new TaskContext(
                        UUID.randomUUID(),
                        UUID.randomUUID(),
                        null,
                        Map.of()
                )
        );
    }

    @Test
    void shouldRejectBlankTaskId() {

        assertThrows(
                IllegalArgumentException.class,
                () -> new TaskContext(
                        UUID.randomUUID(),
                        UUID.randomUUID(),
                        " ",
                        Map.of()
                )
        );
    }
}
