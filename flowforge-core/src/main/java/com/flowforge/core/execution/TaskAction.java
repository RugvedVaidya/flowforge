package com.flowforge.core.execution;

@FunctionalInterface
public interface TaskAction {
    void execute() throws Exception;
}
