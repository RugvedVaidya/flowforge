package com.flowforge.core.execution;

import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;

class TaskAttemptTest {

    @Test
    void shouldCreateAttempt() {

        TaskAttempt attempt = new TaskAttempt(1);

        assertNotNull(attempt.getId());
        assertEquals(1, attempt.getAttemptNumber());
        assertEquals(TaskAttemptStatus.CREATED, attempt.getStatus());
        assertNotNull(attempt.getCreatedAt());
        assertNull(attempt.getStartedAt());
        assertNull(attempt.getFinishedAt());
    }

    @Test
    void shouldRejectInvalidAttemptNumber() {

        assertThrows(IllegalArgumentException.class, () -> new TaskAttempt(0));
    }

    @Test
    void shouldStartAttempt() {

        TaskAttempt attempt = new TaskAttempt(1);

        attempt.start();

        assertEquals(TaskAttemptStatus.RUNNING, attempt.getStatus());
        assertNotNull(attempt.getStartedAt());
        assertNull(attempt.getFinishedAt());
    }

    @Test
    void shouldCompleteAttempt() {

        TaskAttempt attempt = new TaskAttempt(1);

        attempt.start();
        attempt.complete();

        assertEquals(TaskAttemptStatus.SUCCEEDED, attempt.getStatus());
        assertNotNull(attempt.getStartedAt());
        assertNotNull(attempt.getFinishedAt());
        assertNull(attempt.getFailureMessage());
    }

    @Test
    void shouldFailAttempt() {

        TaskAttempt attempt = new TaskAttempt(1);

        attempt.start();
        attempt.fail("Connection timeout");

        assertEquals(TaskAttemptStatus.FAILED, attempt.getStatus());
        assertEquals("Connection timeout", attempt.getFailureMessage());
        assertNotNull(attempt.getFinishedAt());
    }

    @Test
    void shouldRejectStartingAttemptTwice() {

        TaskAttempt attempt = new TaskAttempt(1);
        attempt.start();

        assertThrows(IllegalStateException.class, attempt::start);
    }

    @Test
    void shouldRejectCompletingAttemptBeforeStarting() {

        TaskAttempt attempt = new TaskAttempt(1);
        assertThrows(IllegalStateException.class, attempt::complete);
    }

    @Test
    void shouldRejectFailingAttemptWithInvalidMessage() {

        TaskAttempt attempt = new TaskAttempt(1);
        attempt.start();

        assertThrows(IllegalArgumentException.class, () -> attempt.fail(" "));
    }

    @Test
    void shouldRejectCompletingFailedAttempt() {

        TaskAttempt attempt = new TaskAttempt(1);

        attempt.start();
        attempt.fail("Temporary failure");

        assertThrows(IllegalStateException.class, attempt::complete);
    }

    @Test
    void shouldGenerateUniqueAttemptIds() {

        TaskAttempt first = new TaskAttempt(1);
        TaskAttempt second = new TaskAttempt(2);

        assertNotEquals(first.getId(), second.getId());
    }


    @Test
    void shouldCancelRunningAttempt() {

        TaskAttempt attempt = new TaskAttempt(1);

        attempt.start();
        attempt.cancel();

        assertEquals(
                TaskAttemptStatus.CANCELLED,
                attempt.getStatus()
        );

        assertNotNull(attempt.getFinishedAt());
    }

    @Test
    void shouldTreatCancelledAttemptAsTerminal() {

        TaskAttempt attempt = new TaskAttempt(1);

        attempt.start();
        attempt.cancel();

        assertTrue(attempt.getStatus().isTerminal());
    }

    @Test
    void shouldRejectCancellingNonRunningAttempt() {

        TaskAttempt attempt = new TaskAttempt(1);

        assertThrows(
                IllegalStateException.class,
                attempt::cancel
        );
    }

}