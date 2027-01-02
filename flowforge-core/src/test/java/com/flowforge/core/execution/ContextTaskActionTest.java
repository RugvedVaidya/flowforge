
package com.flowforge.core.execution;

import static org.junit.jupiter.api.Assertions.*;

import java.util.UUID;
import java.util.concurrent.atomic.AtomicInteger;

import org.junit.jupiter.api.Test;

class ContextTaskActionTest {

    @Test
    void shouldExecuteActionWithTaskContext() throws Exception {

        TaskContext context = new TaskContext(
                UUID.randomUUID(),
                UUID.randomUUID(),
                "task-1",
                java.util.Map.of("input", 100)
        );

        ContextTaskAction action = taskContext -> {
            int input = (int) taskContext.getInput("input");

            taskContext.setOutput("result", input * 2);
        };

        action.execute(context);

        assertEquals(200, context.getOutput("result"));
    }

    @Test
    void shouldAllowActionToModifyContextOutputs() throws Exception {

        TaskContext context = new TaskContext(
                UUID.randomUUID(),
                UUID.randomUUID(),
                "task-1",
                java.util.Map.of()
        );

        ContextTaskAction action = taskContext -> {
            taskContext.setOutput("status", "SUCCESS");
            taskContext.setOutput("count", 50);
        };

        action.execute(context);

        assertEquals("SUCCESS", context.getOutput("status"));
        assertEquals(50, context.getOutput("count"));
    }

    @Test
    void shouldSupportMultipleContextOperations() throws Exception {

        TaskContext context = new TaskContext(
                UUID.randomUUID(),
                UUID.randomUUID(),
                "task-1",
                java.util.Map.of("amount", 500)
        );

        AtomicInteger executionCount = new AtomicInteger();

        ContextTaskAction action = taskContext -> {
            int amount = (int) taskContext.getInput("amount");

            taskContext.setOutput("processedAmount", amount + 100);

            executionCount.incrementAndGet();
        };

        action.execute(context);

        assertEquals(600, context.getOutput("processedAmount"));
        assertEquals(1, executionCount.get());
    }
}
