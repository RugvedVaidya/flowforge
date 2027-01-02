
package com.flowforge.core.execution;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.*;

class TaskAttemptSnapshotTest {

    @Test
    void shouldCaptureAttemptState() {
        TaskAttempt attempt = new TaskAttempt(1);
        attempt.start();

        TaskAttemptSnapshot snapshot =
                TaskAttemptSnapshot.from(attempt);

        assertEquals(attempt.getId(), snapshot.getId());
        assertEquals(1, snapshot.getAttemptNumber());
        assertEquals(TaskAttemptStatus.RUNNING, snapshot.getStatus());
        assertNotNull(snapshot.getCreatedAt());
        assertNotNull(snapshot.getStartedAt());
        assertNull(snapshot.getFinishedAt());
        assertNull(snapshot.getFailureMessage());
    }

    @Test
    void snapshotShouldRemainUnchangedAfterAttemptCompletes() {
        TaskAttempt attempt = new TaskAttempt(1);
        attempt.start();

        TaskAttemptSnapshot snapshot =
                TaskAttemptSnapshot.from(attempt);

        attempt.complete();

        assertEquals(TaskAttemptStatus.RUNNING, snapshot.getStatus());
        assertNull(snapshot.getFinishedAt());

        assertEquals(TaskAttemptStatus.SUCCEEDED, attempt.getStatus());
        assertNotNull(attempt.getFinishedAt());
    }

    @Test
    void shouldCaptureFailedAttempt() {
        TaskAttempt attempt = new TaskAttempt(1);
        attempt.start();
        attempt.fail("Something went wrong");

        TaskAttemptSnapshot snapshot =
                TaskAttemptSnapshot.from(attempt);

        assertEquals(TaskAttemptStatus.FAILED, snapshot.getStatus());
        assertEquals("Something went wrong", snapshot.getFailureMessage());
        assertNotNull(snapshot.getFinishedAt());
    }

    @Test
    void shouldRejectNullAttempt() {
        assertThrows(
                NullPointerException.class,
                () -> TaskAttemptSnapshot.from(null)
        );
    }

    @Test
    void shouldRejectInvalidAttemptNumber() {
        assertThrows(
                IllegalArgumentException.class,
                () -> new TaskAttemptSnapshot(
                        java.util.UUID.randomUUID(),
                        0,
                        java.time.Instant.now(),
                        TaskAttemptStatus.CREATED,
                        null,
                        null,
                        null
                )
        );
    }

    @Test
    void shouldRejectNullSnapshotFields() {
        assertThrows(
                NullPointerException.class,
                () -> new TaskAttemptSnapshot(
                        null,
                        1,
                        java.time.Instant.now(),
                        TaskAttemptStatus.CREATED,
                        null,
                        null,
                        null
                )
        );
    }
}
