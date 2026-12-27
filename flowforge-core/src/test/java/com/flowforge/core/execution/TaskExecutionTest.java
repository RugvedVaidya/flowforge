
package com.flowforge.core.execution;

import com.flowforge.core.task.TaskDefinition;
import org.junit.jupiter.api.Test;
import java.time.Instant;
import java.time.Duration;

import static org.junit.jupiter.api.Assertions.*;

class TaskExecutionTest {

    private TaskDefinition createTask() {
        return new TaskDefinition("task-1", "Process Payment"
        );
    }

    @Test
    void shouldCreateExecutionInPendingState() {

        TaskExecution execution = new TaskExecution(createTask());

        assertEquals(TaskStatus.PENDING, execution.getStatus());
        assertNotNull(execution.getId());
        assertNotNull(execution.getCreatedAt());
        assertNull(execution.getStartedAt());
        assertNull(execution.getFinishedAt());
        assertNull(execution.getFailureMessage());
    }

    @Test
    void shouldRejectNullTaskDefinition() {
        assertThrows(NullPointerException.class, () -> new TaskExecution(null));
    }

    @Test
    void shouldGenerateUniqueExecutionIds() {

        TaskExecution first = new TaskExecution(createTask());
        TaskExecution second = new TaskExecution(createTask());
        assertNotEquals(first.getId(), second.getId());
    }

    @Test
    void shouldMovePendingTaskToReady() {

        TaskExecution execution = new TaskExecution(createTask());
        execution.markReady();

        assertEquals(TaskStatus.READY, execution.getStatus());
    }

    @Test
    void shouldMoveReadyTaskToRunning() {

        TaskExecution execution = new TaskExecution(createTask());
        execution.markReady();
        execution.start();

        assertEquals(TaskStatus.RUNNING, execution.getStatus());
        assertNotNull(execution.getStartedAt());
    }

    @Test
    void shouldCompleteRunningTask() {

        TaskExecution execution = new TaskExecution(createTask());
        execution.markReady();
        execution.start();
        execution.complete();

        assertEquals(TaskStatus.COMPLETED, execution.getStatus());
        assertNotNull(execution.getFinishedAt());
        assertNull(execution.getFailureMessage());
    }

    @Test
    void shouldFailRunningTask() {

        TaskExecution execution = new TaskExecution(createTask());

        execution.markReady();
        execution.start();
        execution.fail("Payment gateway unavailable");

        assertEquals(TaskStatus.FAILED, execution.getStatus());
        assertEquals("Payment gateway unavailable", execution.getFailureMessage());
        assertNotNull(execution.getFinishedAt());
    }

    @Test
    void shouldRejectEmptyFailureMessage() {

        TaskExecution execution = new TaskExecution(createTask());

        execution.markReady();
        execution.start();

        assertThrows(IllegalArgumentException.class, () -> execution.fail(" "));
        assertEquals(TaskStatus.RUNNING, execution.getStatus());
    }

    @Test
    void shouldCancelPendingTask() {

        TaskExecution execution = new TaskExecution(createTask());
        execution.cancel();

        assertEquals(TaskStatus.CANCELLED, execution.getStatus());
        assertNotNull(execution.getFinishedAt());
    }

    @Test
    void shouldCancelReadyTask() {

        TaskExecution execution = new TaskExecution(createTask());
        execution.markReady();
        execution.cancel();

        assertEquals(TaskStatus.CANCELLED, execution.getStatus());
    }

    @Test
    void shouldRejectStartingPendingTask() {

        TaskExecution execution = new TaskExecution(createTask());
        assertThrows(IllegalStateException.class, execution::start);
        assertEquals(TaskStatus.PENDING, execution.getStatus());
    }

    @Test
    void shouldRejectCompletingTaskThatHasNotStarted() {

        TaskExecution execution = new TaskExecution(createTask());
        assertThrows(IllegalStateException.class,execution::complete);
    }

    @Test
    void shouldRejectCancellingRunningTask() {

        TaskExecution execution = new TaskExecution(createTask());
        execution.markReady();
        execution.start();

        assertThrows(IllegalStateException.class, execution::cancel);
        assertEquals(TaskStatus.RUNNING, execution.getStatus());
    }

    @Test
    void shouldRejectCompletingTaskTwice() {

        TaskExecution execution = new TaskExecution(createTask());

        execution.markReady();
        execution.start();
        execution.complete();

        assertThrows( IllegalStateException.class, execution::complete);
        assertEquals(TaskStatus.COMPLETED, execution.getStatus());
    }

    @Test
    void shouldIdentifyTerminalStatuses() {

        assertTrue(TaskStatus.COMPLETED.isTerminal());
        assertTrue(TaskStatus.FAILED.isTerminal());
        assertTrue(TaskStatus.CANCELLED.isTerminal());

        assertFalse(TaskStatus.PENDING.isTerminal());
        assertFalse(TaskStatus.READY.isTerminal());
        assertFalse(TaskStatus.RUNNING.isTerminal());
    }

    @Test 
    void shouldSkipPendingTask() {
        TaskExecution execution = new TaskExecution(createTask());
        execution.skip();

        assertEquals(TaskStatus.SKIPPED, execution.getStatus());
        assertNotNull(execution.getFinishedAt());
        assertTrue(execution.getStatus().isTerminal());
    }

    @Test
    void shouldRejectSkippingReadyTask() {
        TaskExecution execution = new TaskExecution(createTask());
        execution.markReady();

        assertThrows(IllegalStateException.class, execution::skip);
        assertEquals(TaskStatus.READY, execution.getStatus());
    }

    @Test
void shouldCreateTaskExecutionWithRetryPolicy() {

    TaskDefinition task = new TaskDefinition("task-1", "Extract data");
    RetryPolicy policy = new RetryPolicy(
            3,
            Duration.ofSeconds(2),
            Duration.ofSeconds(10),
            2
    );

    TaskExecution execution = new TaskExecution(task, policy);

    assertEquals(TaskStatus.PENDING, execution.getStatus());
    assertEquals(0, execution.getAttemptCount());
    assertTrue(execution.getAttempts().isEmpty());
}

@Test
void shouldCreateNewAttemptWhenTaskStarts() {

    TaskDefinition task = new TaskDefinition("task-1", "Extract data");
    TaskExecution execution = new TaskExecution(task);

    execution.markReady();
    execution.start();

    assertEquals(TaskStatus.RUNNING, execution.getStatus());
    assertEquals(1, execution.getAttemptCount());
    assertEquals(TaskAttemptStatus.RUNNING, execution.getAttempts().get(0).getStatus());
}

@Test
void shouldMoveTaskToRetryWaitingAfterRetryableFailure() {

    TaskDefinition task = new TaskDefinition("task-1", "Extract data");
    RetryPolicy policy = new RetryPolicy(
            3,
            Duration.ofSeconds(2),
            Duration.ofSeconds(10),
            2
    );
    TaskExecution execution = new TaskExecution(task, policy);

    execution.markReady();
    execution.start();
    execution.fail("Connection timeout");

    assertEquals(TaskStatus.RETRY_WAITING, execution.getStatus());
    assertEquals(1, execution.getAttemptCount());
    assertEquals("Connection timeout", execution.getFailureMessage());
}

@Test
void shouldReturnRetryDelay() {

    TaskDefinition task = new TaskDefinition("task-1", "Extract data");
    RetryPolicy policy = new RetryPolicy(
            3,
            Duration.ofSeconds(2),
            Duration.ofSeconds(10),
            2
    );
    TaskExecution execution = new TaskExecution(task, policy);

    execution.markReady();
    execution.start();
    execution.fail("Temporary failure");

    assertEquals(Duration.ofSeconds(2), execution.getNextRetryDelay());
}

@Test
void shouldCreateNewAttemptAfterRetry() {

    TaskDefinition task = new TaskDefinition("task-1", "Extract data");
    RetryPolicy policy = new RetryPolicy(
            3,
            Duration.ofSeconds(2),
            Duration.ofSeconds(10),
            2
    );
    TaskExecution execution = new TaskExecution(task, policy);

    execution.markReady();
    execution.start();
    execution.fail("First attempt failed");
    execution.prepareForRetry();
    execution.start();

    assertEquals(TaskStatus.RUNNING, execution.getStatus());
    assertEquals(2, execution.getAttemptCount());
    assertEquals(1, execution.getAttempts().get(0).getAttemptNumber());
    assertEquals(2, execution.getAttempts().get(1).getAttemptNumber());
}

@Test
void shouldPreserveFailedAttemptHistoryAfterSuccessfulRetry() {

    TaskDefinition task = new TaskDefinition("task-1", "Extract data");
    RetryPolicy policy = new RetryPolicy(
            3,
            Duration.ofSeconds(2),
            Duration.ofSeconds(10),
            2
    );
    TaskExecution execution = new TaskExecution(task, policy);

    execution.markReady();
    execution.start();
    execution.fail("First attempt failed");
    execution.prepareForRetry();
    execution.start();
    execution.complete();

    assertEquals(TaskStatus.COMPLETED, execution.getStatus());
    assertEquals(2, execution.getAttemptCount());
    assertEquals(TaskAttemptStatus.FAILED, execution.getAttempts().get(0).getStatus());
    assertEquals(TaskAttemptStatus.SUCCEEDED, execution.getAttempts().get(1).getStatus());
}

@Test
void shouldMarkTaskFailedAfterMaximumAttempts() {

    TaskDefinition task = new TaskDefinition("task-1", "Extract data");
    RetryPolicy policy = new RetryPolicy(
            2,
            Duration.ofSeconds(2),
            Duration.ofSeconds(10),
            2
    );
    TaskExecution execution = new TaskExecution(task, policy);

    execution.markReady();
    execution.start();
    execution.fail("First failure");
    execution.prepareForRetry();
    execution.start();
    execution.fail("Second failure");

    assertEquals(TaskStatus.FAILED, execution.getStatus());
    assertEquals(2, execution.getAttemptCount());
    assertNotNull(execution.getFinishedAt());
}

@Test
void shouldNotAllowRetryPreparationWhenTaskIsNotWaiting() {

    TaskDefinition task = new TaskDefinition("task-1", "Extract data");
    TaskExecution execution = new TaskExecution(task);

    assertThrows(IllegalStateException.class, execution::prepareForRetry);
}


@Test
void shouldAllowCancellingTaskWaitingForRetry() {
    RetryPolicy policy = new RetryPolicy(
            3,
            Duration.ofSeconds(2),
            Duration.ofSeconds(10),
            2
    );

    TaskExecution execution = new TaskExecution(createTask(), policy);
    execution.markReady();
    execution.start();
    execution.fail("Temporary failure");

    execution.cancel();

    assertEquals(TaskStatus.CANCELLED, execution.getStatus());
    assertNotNull(execution.getFinishedAt());
}

@Test
void shouldRequestCancellationOfRunningTask() {
    TaskExecution execution = new TaskExecution(createTask());
    execution.markReady();
    execution.start();

    execution.requestCancellation();

    assertTrue(execution.isCancellationRequested());
    assertEquals(TaskStatus.RUNNING, execution.getStatus());
}

@Test
void shouldMarkRunningTaskCancelledAfterCancellationRequest() {
    TaskExecution execution = new TaskExecution(createTask());
    execution.markReady();
    execution.start();

    execution.requestCancellation();
    execution.markCancelled();

    assertEquals(TaskStatus.CANCELLED, execution.getStatus());
    assertEquals(
            TaskAttemptStatus.CANCELLED,
            execution.getAttempts().get(0).getStatus()
    );
    assertNotNull(execution.getFinishedAt());
}

@Test
void shouldRejectMarkingTaskCancelledWithoutRequest() {
    TaskExecution execution = new TaskExecution(createTask());
    execution.markReady();
    execution.start();

    assertThrows(IllegalStateException.class, execution::markCancelled);

    assertEquals(TaskStatus.RUNNING, execution.getStatus());
    assertEquals(
            TaskAttemptStatus.RUNNING,
            execution.getAttempts().get(0).getStatus()
    );
}

@Test
void shouldRejectRequestingCancellationOfNonRunningTask() {
    TaskExecution execution = new TaskExecution(createTask());

    assertThrows(
            IllegalStateException.class,
            execution::requestCancellation
    );

    assertFalse(execution.isCancellationRequested());
}

}
