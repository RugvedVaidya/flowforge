package com.flowforge.core.execution;

import java.time.Duration;
import java.util.Objects;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture; 
import java.util.concurrent.TimeUnit;

public final class RetryScheduler {
    
    private final ScheduledExecutorService scheduler;

    public RetryScheduler(ScheduledExecutorService scheduler) {
        this.scheduler = Objects.requireNonNull(scheduler, "scheduled executor cannot be null");
    }

    public ScheduledFuture<?> schedule(Runnable retryAction, Duration delay) {

        Objects.requireNonNull(retryAction, "retry action cannot be null");
        Objects.requireNonNull(delay, "delay cannot be null");

        if(delay.isNegative()) {
            throw new IllegalArgumentException("retry delay cannot be negative");
        }

        long delayNanos;

        try{
            delayNanos = delay.toNanos();
        } catch (ArithmeticException exception) {
            throw new IllegalArgumentException("retry delay is too large", exception);
        }

        return scheduler.schedule(retryAction, delayNanos, TimeUnit.NANOSECONDS);
    }
}
