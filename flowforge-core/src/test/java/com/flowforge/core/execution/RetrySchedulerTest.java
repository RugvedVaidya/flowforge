package com.flowforge.core.execution;

import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.junit.jupiter.api.Assertions.*;

class RetrySchedulerTest {

    @Test
    void shouldExecuteRetryActionAfterDelay() throws InterruptedException {

        ScheduledExecutorService executor =
                Executors.newSingleThreadScheduledExecutor();

        try {
            RetryScheduler retryScheduler =
                    new RetryScheduler(executor);

            CountDownLatch latch = new CountDownLatch(1);

            retryScheduler.schedule(
                    latch::countDown,
                    Duration.ofMillis(100)
            );

            assertTrue(
                    latch.await(2, TimeUnit.SECONDS),
                    "Retry action was not executed"
            );

        } finally {
            executor.shutdownNow();
        }
    }

    @Test
    void shouldReturnScheduledFuture() {

        ScheduledExecutorService executor =
                Executors.newSingleThreadScheduledExecutor();

        try {
            RetryScheduler retryScheduler =
                    new RetryScheduler(executor);

            ScheduledFuture<?> future = retryScheduler.schedule(
                    () -> { },
                    Duration.ofSeconds(5)
            );

            assertNotNull(future);
            assertFalse(future.isDone());

            future.cancel(false);

        } finally {
            executor.shutdownNow();
        }
    }

    @Test
    void shouldRejectNegativeDelay() {

        ScheduledExecutorService executor =
                Executors.newSingleThreadScheduledExecutor();

        try {
            RetryScheduler retryScheduler =
                    new RetryScheduler(executor);

            assertThrows(
                    IllegalArgumentException.class,
                    () -> retryScheduler.schedule(
                            () -> { },
                            Duration.ofSeconds(-1)
                    )
            );

        } finally {
            executor.shutdownNow();
        }
    }

    @Test
    void shouldRejectNullRetryAction() {

        ScheduledExecutorService executor =
                Executors.newSingleThreadScheduledExecutor();

        try {
            RetryScheduler retryScheduler =
                    new RetryScheduler(executor);

            assertThrows(
                    NullPointerException.class,
                    () -> retryScheduler.schedule(
                            null,
                            Duration.ofSeconds(1)
                    )
            );

        } finally {
            executor.shutdownNow();
        }
    }

    @Test
    void shouldRejectNullDelay() {

        ScheduledExecutorService executor =
                Executors.newSingleThreadScheduledExecutor();

        try {
            RetryScheduler retryScheduler =
                    new RetryScheduler(executor);

            assertThrows(
                    NullPointerException.class,
                    () -> retryScheduler.schedule(
                            () -> { },
                            null
                    )
            );

        } finally {
            executor.shutdownNow();
        }
    }

    @Test
    void shouldNotExecuteCancelledRetry() throws InterruptedException {

        ScheduledExecutorService executor =
                Executors.newSingleThreadScheduledExecutor();

        try {
            RetryScheduler retryScheduler =
                    new RetryScheduler(executor);

            AtomicBoolean executed = new AtomicBoolean(false);

            ScheduledFuture<?> future = retryScheduler.schedule(
                    () -> executed.set(true),
                    Duration.ofSeconds(2)
            );

            assertTrue(future.cancel(false));

            Thread.sleep(100);

            assertFalse(executed.get());

        } finally {
            executor.shutdownNow();
        }
    }
}