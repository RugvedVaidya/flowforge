package com.flowforge.core.execution;

public enum TaskStatus {

    PENDING,
    READY,
    RUNNING,
    RETRY_WAITING,
    COMPLETED,
    FAILED,
    CANCELLED,
    SKIPPED,
    TIMED_OUT;

    public boolean isTerminal() {
        return this == COMPLETED
                || this == FAILED
                || this == CANCELLED
                || this == SKIPPED
                || this == TIMED_OUT;
    }
}