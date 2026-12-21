package com.flowforge.core.execution;

public enum TaskStatus {
    
    PENDING,
    READY,
    RUNNING,
    COMPLETED,
    FAILED,
    CANCELLED;

    public boolean isTerminal() {
        return this == COMPLETED || this == FAILED || this == CANCELLED;
    }
}
