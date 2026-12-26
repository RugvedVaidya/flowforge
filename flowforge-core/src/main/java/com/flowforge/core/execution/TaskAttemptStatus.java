package com.flowforge.core.execution;

public enum TaskAttemptStatus {
    
    CREATED,
    RUNNING,
    SUCCEEDED,
    FAILED;

    public boolean isTerminal() {
        return this == SUCCEEDED || this == FAILED;
    }
}