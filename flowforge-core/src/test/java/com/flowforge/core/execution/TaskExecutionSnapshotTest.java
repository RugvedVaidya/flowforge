
package com.flowforge.core.execution;

import com.flowforge.core.task.TaskDefinition;

import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.List;

import static org.junit.jupiter.api.Assertions.*;

class TaskExecutionSnapshotTest {

    private TaskExecution createTaskExecution() {
        return new TaskExecution(
                new TaskDefinition("task-1", "Task One"),
                new RetryPolicy(
                        2,
                        Duration.ZERO,
                        Duration.ZERO,
                        1L
                )
        );
    }

    @Test
    void shouldCaptureTaskExecutionState() {
        TaskExecution execution = createTaskExecution();

        TaskExecutionSnapshot snapshot =
                TaskExecutionSnapshot.from(execution);

        assertEquals(execution.getId(), snapshot.getId());
        assertEquals("task-1", snapshot.getTaskId());
        assertEquals("Task One", snapshot.getTaskName());
        assertEquals(TaskStatus.PENDING, snapshot.getStatus());
        assertNotNull(snapshot.getCreatedAt());
        assertNull(snapshot.getStartedAt());
        assertNull(snapshot.getFinishedAt());
        assertEquals(0, snapshot.getAttemptCount());
        assertTrue(snapshot.getAttempts().isEmpty());
        assertTrue(snapshot.getResult().isEmpty());
    }

    @Test
    void shouldCaptureRunningTaskAndAttempt() {
        TaskExecution execution = createTaskExecution();

        execution.markReady();
        execution.start();

        TaskExecutionSnapshot snapshot =
                TaskExecutionSnapshot.from(execution);

        assertEquals(TaskStatus.RUNNING, snapshot.getStatus());
        assertNotNull(snapshot.getStartedAt());
        assertEquals(1, snapshot.getAttemptCount());

        TaskAttemptSnapshot attemptSnapshot =
                snapshot.getAttempts().get(0);

        assertEquals(1, attemptSnapshot.getAttemptNumber());
        assertEquals(TaskAttemptStatus.RUNNING, attemptSnapshot.getStatus());
    }

    @Test
    void snapshotShouldRemainUnchangedAfterTaskCompletes() {
        TaskExecution execution = createTaskExecution();

        execution.markReady();
        execution.start();

        TaskExecutionSnapshot snapshot =
                TaskExecutionSnapshot.from(execution);

        execution.complete();

        assertEquals(TaskStatus.RUNNING, snapshot.getStatus());
        assertEquals(
                TaskAttemptStatus.RUNNING,
                snapshot.getAttempts().get(0).getStatus()
        );

        assertEquals(TaskStatus.COMPLETED, execution.getStatus());
        assertEquals(
                TaskAttemptStatus.SUCCEEDED,
                execution.getAttempts().get(0).getStatus()
        );
    }

    @Test
    void shouldCaptureFailedTaskAndAttemptHistory() {
        TaskExecution execution = createTaskExecution();

        execution.markReady();
        execution.start();
        execution.fail("First attempt failed");

        TaskExecutionSnapshot snapshot =
                TaskExecutionSnapshot.from(execution);

        assertEquals(TaskStatus.RETRY_WAITING, snapshot.getStatus());
        assertEquals("First attempt failed", snapshot.getFailureMessage());
        assertEquals(1, snapshot.getAttemptCount());

        assertEquals(
                TaskAttemptStatus.FAILED,
                snapshot.getAttempts().get(0).getStatus()
        );
    }

    @Test
    void shouldCaptureRetryHistory() {
        TaskExecution execution = createTaskExecution();

        execution.markReady();
        execution.start();
        execution.fail("First attempt failed");

        execution.prepareForRetry();
        execution.start();
        execution.complete();

        TaskExecutionSnapshot snapshot =
                TaskExecutionSnapshot.from(execution);

        assertEquals(TaskStatus.COMPLETED, snapshot.getStatus());
        assertEquals(2, snapshot.getAttemptCount());

        assertEquals(
                TaskAttemptStatus.FAILED,
                snapshot.getAttempts().get(0).getStatus()
        );

        assertEquals(
                TaskAttemptStatus.SUCCEEDED,
                snapshot.getAttempts().get(1).getStatus()
        );
    }

    @Test
    void shouldExposeUnmodifiableAttemptList() {
        TaskExecution execution = createTaskExecution();

        execution.markReady();
        execution.start();

        TaskExecutionSnapshot snapshot =
                TaskExecutionSnapshot.from(execution);

        assertThrows(
                UnsupportedOperationException.class,
                () -> snapshot.getAttempts().add(
                        TaskAttemptSnapshot.from(
                                new TaskAttempt(2)
                        )
                )
        );
    }

    @Test
    void shouldRejectNullExecution() {
        assertThrows(
                NullPointerException.class,
                () -> TaskExecutionSnapshot.from(null)
        );
    }

    @Test
    void shouldRejectNullAttemptsList() {
        assertThrows(
                NullPointerException.class,
                () -> new TaskExecutionSnapshot(
                        java.util.UUID.randomUUID(),
                        "task-1",
                        "Task One",
                        TaskStatus.PENDING,
                        java.time.Instant.now(),
                        null,
                        null,
                        null,
                        false,
                        null,
                        null
                )
        );
    }
}
