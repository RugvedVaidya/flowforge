
package com.flowforge.core.workflow;

import com.flowforge.core.execution.TaskResult;
import com.flowforge.core.execution.TaskStatus;
import com.flowforge.core.task.TaskDefinition;
import com.flowforge.core.dag.DAG;
import com.flowforge.core.dag.DAGNode;

import org.junit.jupiter.api.Test;

import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;

class WorkflowExecutionResultTest {

    private WorkflowDefinition createWorkflow() {

        DAG dag = new DAG();

        dag.addNode(new DAGNode("extract"));
        dag.addNode(new DAGNode("clean"));
        dag.addNode(new DAGNode("validate"));
        dag.addNode(new DAGNode("load"));

        dag.addEdge("extract", "clean");
        dag.addEdge("extract", "validate");
        dag.addEdge("clean", "load");
        dag.addEdge("validate", "load");

        return new WorkflowDefinition(
                "customer-pipeline",
                "Customer Pipeline",
                1,
                Map.of(
                        "extract", new TaskDefinition("extract", "Extract"),
                        "clean", new TaskDefinition("clean", "Clean"),
                        "validate", new TaskDefinition("validate", "Validate"),
                        "load", new TaskDefinition("load", "Load")
                ),
                dag
        );
    }

    private void completeWithResult(
            WorkflowExecution execution,
            String taskId,
            Map<String, Object> outputs) {

        execution.startTask(taskId);

        var taskExecution = execution.getExecution(taskId);

        TaskResult result = new TaskResult(
                taskExecution.getId(),
                outputs
        );

        execution.completeTask(
                taskId,
                result,
                taskExecution.getCurrentAttemptId()
        );
    }

    @Test
    void shouldRetrievePredecessorResult() {

        WorkflowExecution execution =
                new WorkflowExecution(createWorkflow());

        completeWithResult(
                execution,
                "extract",
                Map.of("customers", "customer-data")
        );

        TaskResult result = execution.getPredecessorResult(
                "clean",
                "extract"
        );

        assertEquals(
                "customer-data",
                result.getOutput("customers")
        );
    }

    @Test
    void shouldRetrieveSpecificPredecessorOutput() {

        WorkflowExecution execution =
                new WorkflowExecution(createWorkflow());

        completeWithResult(
                execution,
                "extract",
                Map.of("customers", "customer-data")
        );

        assertEquals(
                "customer-data",
                execution.getPredecessorOutput(
                        "clean",
                        "extract",
                        "customers"
                )
        );
    }

    @Test
    void shouldRetrieveMultiplePredecessorResults() {

        WorkflowExecution execution =
                new WorkflowExecution(createWorkflow());

        completeWithResult(
                execution,
                "extract",
                Map.of("customers", "customer-data")
        );

        completeWithResult(
                execution,
                "clean",
                Map.of("count", 100)
        );

        completeWithResult(
                execution,
                "validate",
                Map.of("count", 95)
        );

        Map<String, TaskResult> results =
                execution.getPredecessorResults("load");

        assertEquals(2, results.size());

        assertEquals(
                100,
                results.get("clean").getOutput("count")
        );

        assertEquals(
                95,
                results.get("validate").getOutput("count")
        );
    }

    @Test
    void shouldNotAllowRetrievingNonPredecessorResult() {

        WorkflowExecution execution =
                new WorkflowExecution(createWorkflow());

        assertThrows(
                IllegalArgumentException.class,
                () -> execution.getPredecessorResult(
                        "load",
                        "extract"
                )
        );
    }

    @Test
    void shouldNotRetrieveResultsBeforeDependenciesComplete() {

        WorkflowExecution execution =
                new WorkflowExecution(createWorkflow());

        assertThrows(
                IllegalStateException.class,
                () -> execution.getPredecessorResults("clean")
        );
    }

    @Test
    void shouldRejectMissingPredecessorResult() {

        WorkflowExecution execution =
                new WorkflowExecution(createWorkflow());

        execution.startTask("extract");
        execution.completeTask("extract");

        assertThrows(
                IllegalStateException.class,
                () -> execution.getPredecessorResult(
                        "clean",
                        "extract"
                )
        );
    }

    @Test
    void shouldReturnImmutablePredecessorResults() {

        WorkflowExecution execution =
                new WorkflowExecution(createWorkflow());

        completeWithResult(
                execution,
                "extract",
                Map.of("customers", "customer-data")
        );

        Map<String, TaskResult> results =
                execution.getPredecessorResults("clean");

        assertThrows(
                UnsupportedOperationException.class,
                () -> results.clear()
        );
    }

    @Test
    void shouldUnlockSuccessorAfterResultPublication() {

        WorkflowExecution execution =
                new WorkflowExecution(createWorkflow());

        completeWithResult(
                execution,
                "extract",
                Map.of("customers", "customer-data")
        );

        assertEquals(
                TaskStatus.READY,
                execution.getTaskStatus("clean")
        );

        assertEquals(
                TaskStatus.READY,
                execution.getTaskStatus("validate")
        );
    }
}
