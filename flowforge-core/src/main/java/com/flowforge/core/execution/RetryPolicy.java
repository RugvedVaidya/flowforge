package com.flowforge.core.execution;

import java.time.Duration;
import java.util.Objects;

public final class RetryPolicy {
    
    private final int maxAttempts;
    private final Duration initialDelay;
    private final Duration maxDelay;
    private final long backofMultiplier;

    public RetryPolicy(int maxAttempts, Duration initialDelay, Duration maxDelay, long backofMultiplier) {

        if(maxAttempts < 1) {
            throw new IllegalArgumentException("maximum attempts must be at least 1");
        }

        this.initialDelay = Objects.requireNonNull(initialDelay, "inital delay cannot be null");
        this.maxDelay = Objects.requireNonNull(maxDelay, "maximum delay cannot be null");

        if(maxDelay.isNegative()) {
            throw new IllegalArgumentException("maximium delay cannot be negative");
        }

        if(initialDelay.isNegative()) {
            throw new IllegalArgumentException("initial delay cannot be negative");
        }

        if(maxDelay.compareTo(initialDelay) < 0) {
            throw new IllegalArgumentException("maximum multiplier must be at least 1");
        }

        if(backofMultiplier < 1) {
            throw new IllegalArgumentException("backoff multiplier must be at least 1");
        }

        this.maxAttempts = maxAttempts;
        this.backofMultiplier = backofMultiplier;
    }

    public int getMaxAttempts() {
        return maxAttempts;
    }

    public Duration getInitialDelay() {
        return initialDelay;
    }

    public Duration getMaxDelay() {
        return maxDelay;
    }

    public long getBackoffMultiplier() {
        return backofMultiplier;
    }

    public boolean canRetry(int currentAttempts) {
        
        if(currentAttempts < 1) {
            throw new IllegalArgumentException("current attempts must be at least 1");
        }

        return currentAttempts < maxAttempts;
    }

    public Duration getDelayBeforeNextAttempt(int currentAttempt) {

        if(!canRetry(currentAttempt)) {
            throw new IllegalStateException("maximum attempts reached. no further retries allowed");
        }

        Duration delay = initialDelay;

        for(int attempt = 1; attempt < currentAttempt; attempt++) {
            try{
                delay = delay.multipliedBy(backofMultiplier);
            }catch (ArithmeticException exception) {
                return maxDelay;
            }

            if(delay.compareTo(maxDelay) >= 0) {
                return maxDelay;
            }
        }

        return delay;
    }
}
