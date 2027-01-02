
package com.flowforge.core.execution;

@FunctionalInterface
public interface ContextTaskAction {

    void execute(TaskContext context) throws Exception;
}
