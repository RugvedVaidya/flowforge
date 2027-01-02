
package com.flowforge.core.execution;

import com.flowforge.core.task.TaskDefinition;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.Map;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.*;

class TaskExecutionResultTest {

    private TaskExecution createExecution() {
        TaskExecution execution = new TaskExecution(
                new TaskDefinition("extract", "Extract"),
                new RetryPolicy(
                        2,
                        Duration.ZERO,
                        Duration.ofSeconds(5),
                        2L
                )
        );

        execution.markReady();
        return execution;
    }

    @Test
    void shouldPublishResultAfterSuccessfulCompletion() {

        TaskExecution execution = createExecution();

        execution.start();

        UUID attemptId = execution.getCurrentAttemptId();

        TaskResult result = new TaskResult(
                execution.getId(),
                Map.of("customers", "customer-data")
        );

        execution.complete(result, attemptId);

        assertEquals(TaskStatus.COMPLETED, execution.getStatus());
        assertTrue(execution.getResult().isPresent());
        assertEquals(
                "customer-data",
                execution.getResult().orElseThrow()
                        .getOutput("customers")
        );
    }

    @Test
    void shouldNotPublishResultBeforeCompletion() {

        TaskExecution execution = createExecution();

        execution.start();

        assertTrue(execution.getResult().isEmpty());
    }

    @Test
    void shouldRejectResultFromAnotherTaskExecution() {

        TaskExecution execution = createExecution();

        execution.start();

        TaskResult result = new TaskResult(
                UUID.randomUUID(),
                Map.of("customers", "customer-data")
        );

        assertThrows(
                IllegalArgumentException.class,
                () -> execution.complete(
                        result,
                        execution.getCurrentAttemptId()
                )
        );

        assertEquals(TaskStatus.RUNNING, execution.getStatus());
        assertTrue(execution.getResult().isEmpty());
    }

    @Test
    void shouldRejectStaleAttemptResult() {

        TaskExecution execution = createExecution();

        execution.start();

        UUID firstAttemptId = execution.getCurrentAttemptId();

        execution.fail("Temporary failure");

        execution.prepareForRetry();
        execution.start();

        TaskResult result = new TaskResult(
                execution.getId(),
                Map.of("customers", "stale-data")
        );

        assertThrows(
                IllegalStateException.class,
                () -> execution.complete(result, firstAttemptId)
        );

        assertEquals(TaskStatus.RUNNING, execution.getStatus());
        assertTrue(execution.getResult().isEmpty());
    }

    @Test
    void shouldNotPublishResultAfterFailure() {

        TaskExecution execution = createExecution();

        execution.start();
        execution.fail("Extraction failed");

        assertEquals(TaskStatus.RETRY_WAITING, execution.getStatus());
        assertTrue(execution.getResult().isEmpty());
    }

    @Test
    void shouldPublishOnlySuccessfulRetryResult() {

        TaskExecution execution = createExecution();

        execution.start();
        execution.fail("First attempt failed");

        execution.prepareForRetry();
        execution.start();

        TaskResult result = new TaskResult(
                execution.getId(),
                Map.of("customers", "successful-data")
        );

        execution.complete(
                result,
                execution.getCurrentAttemptId()
        );

        assertEquals(TaskStatus.COMPLETED, execution.getStatus());
        assertEquals(2, execution.getAttemptCount());

        assertEquals(
                "successful-data",
                execution.getResult().orElseThrow()
                        .getOutput("customers")
        );
    }

    @Test
    void shouldPreserveLegacyCompleteMethod() {

        TaskExecution execution = createExecution();

        execution.start();
        execution.complete();

        assertEquals(TaskStatus.COMPLETED, execution.getStatus());
        assertTrue(execution.getResult().isEmpty());
    }
}
