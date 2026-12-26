package com.flowforge.core.execution;

import org.junit.jupiter.api.Test;
import java.time.Duration;
import static org.junit.jupiter.api.Assertions.*;

class RetryPolicyTest {

    @Test
    void shouldCreateRetryPolicy() {

        RetryPolicy policy = new RetryPolicy(
                3,
                Duration.ofSeconds(2),
                Duration.ofSeconds(10),
                2
        );

        assertEquals(3, policy.getMaxAttempts());
        assertEquals(Duration.ofSeconds(2), policy.getInitialDelay());
        assertEquals(Duration.ofSeconds(10), policy.getMaxDelay());
        assertEquals(2, policy.getBackoffMultiplier());
    }

    @Test
    void shouldRejectInvalidMaximumAttempts() {

        assertThrows(IllegalArgumentException.class, () -> new RetryPolicy(
                        0,
                        Duration.ofSeconds(2),
                        Duration.ofSeconds(10),
                        2
            )
        );
    }

    @Test
    void shouldRejectNegativeInitialDelay() {

        assertThrows(IllegalArgumentException.class, () -> new RetryPolicy(
                3,
                Duration.ofSeconds(-1),
                Duration.ofSeconds(10),
                2
            )
        );
    }

    @Test
    void shouldRejectMaximumDelaySmallerThanInitialDelay() {

        assertThrows(IllegalArgumentException.class, () -> new RetryPolicy(
                3,
                Duration.ofSeconds(5),
                Duration.ofSeconds(2),
                2
            )
        );
    }

    @Test
    void shouldRejectInvalidBackoffMultiplier() {

        assertThrows(IllegalArgumentException.class, () -> new RetryPolicy(
                3,
                Duration.ofSeconds(2),
                Duration.ofSeconds(10),
                0
            )
        );
    }

    @Test
    void shouldAllowRetryWhenAttemptsRemain() {

        RetryPolicy policy = new RetryPolicy(
            3,
            Duration.ofSeconds(2),
            Duration.ofSeconds(10),
            2
        );

        assertTrue(policy.canRetry(1));
        assertTrue(policy.canRetry(2));
        assertFalse(policy.canRetry(3));
    }

    @Test
    void shouldCalculateExponentialBackoff() {

        RetryPolicy policy = new RetryPolicy(
            4,
            Duration.ofSeconds(2),
            Duration.ofSeconds(20),
            2
        );

        assertEquals(Duration.ofSeconds(2), policy.getDelayBeforeNextAttempt(1));
        assertEquals(Duration.ofSeconds(4), policy.getDelayBeforeNextAttempt(2));
        assertEquals(Duration.ofSeconds(8), policy.getDelayBeforeNextAttempt(3));
    }

    @Test
    void shouldRespectMaximumDelay() {

        RetryPolicy policy = new RetryPolicy(
            5,
            Duration.ofSeconds(3),
            Duration.ofSeconds(10),
            2
        );

        assertEquals(Duration.ofSeconds(6), policy.getDelayBeforeNextAttempt(2));
        assertEquals(Duration.ofSeconds(10), policy.getDelayBeforeNextAttempt(3));
        assertEquals(Duration.ofSeconds(10), policy.getDelayBeforeNextAttempt(4));
    }

    @Test
    void shouldRejectRetryWhenMaximumAttemptsReached() {

        RetryPolicy policy = new RetryPolicy(
            3,
            Duration.ofSeconds(2),
            Duration.ofSeconds(10),
            2
        );
        assertThrows(IllegalStateException.class, () -> policy.getDelayBeforeNextAttempt(3));
    }

    @Test
    void shouldRejectInvalidCurrentAttempt() {

        RetryPolicy policy = new RetryPolicy(3, Duration.ofSeconds(2), Duration.ofSeconds(10),2);
        assertThrows(IllegalArgumentException.class, () -> policy.canRetry(0));
    }
}