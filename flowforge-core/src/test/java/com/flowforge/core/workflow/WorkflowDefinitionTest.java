package com.flowforge.core.workflow;

import com.flowforge.core.dag.DAG;
import com.flowforge.core.dag.DAGNode;
import com.flowforge.core.task.TaskDefinition;

import org.junit.jupiter.api.Test;
import java.util.*;

import static org.junit.jupiter.api.Assertions.*;

public class WorkflowDefinitionTest {
    
    private DAG createDAG() {

        DAG dag = new DAG();

        dag.addNode(new DAGNode("task-1"));
        dag.addNode(new DAGNode("task-2"));
        dag.addNode(new DAGNode("task-3"));

        dag.addEdge("task-1", "task-2");
        dag.addEdge("task-1", "task-3");

        return dag;
    }

    private Map<String, TaskDefinition> createTasks() {

        Map<String, TaskDefinition> tasks = new LinkedHashMap<>();

        tasks.put("task-1", new TaskDefinition("task-1", "Extract Data"));
        tasks.put("task-2", new TaskDefinition("task-2", "Clean Data"));
        tasks.put("task-3", new TaskDefinition("task-3", "Validate Data"));

        return tasks;
    }

    @Test 
    void shouldCreateWorkflowDefinition() {

        WorkflowDefinition workflow = new WorkflowDefinition("workflow-1", "Customer Pipeline", 1, createTasks(), createDAG());

        assertEquals("workflow-1", workflow.getId());
        assertEquals("Customer Pipeline", workflow.getName());
        assertEquals(1, workflow.getVersion());
        assertEquals(3, workflow.getTasks().size());
    }

    @Test 
    void shouldRejectInvalidWorkflowId() {

        assertThrows(IllegalArgumentException.class, () -> new WorkflowDefinition(" ", "Customer Pipeline", 1, createTasks(), createDAG()));
    }

    @Test 
    void shouldRejectInvalidWorkflowName() {

        assertThrows(IllegalArgumentException.class, () -> new WorkflowDefinition("workflow-1", "", 1, createTasks(), createDAG()));
    }

    @Test 
    void shouldRejectInvalidVersion() {

        assertThrows(IllegalArgumentException.class, () -> new WorkflowDefinition("workflow-1", "Customer Pipeline", 0, createTasks(), createDAG()));
    }

    @Test 
    void shouldRejectTaskAndDagMismatch() {

        Map<String, TaskDefinition> tasks = createTasks();
        tasks.remove("task-3");

        assertThrows(IllegalArgumentException.class, () -> new WorkflowDefinition("workflow-1", "Customer Pipeline", 1, tasks, createDAG()));
    }

    @Test 
    void shouldRejectCyclicWorkflow() {

        DAG dag = createDAG();
        dag.addEdge("task-2", "task-1");

        assertThrows(IllegalArgumentException.class, () -> new WorkflowDefinition("workflow-1", "Customer Pipeline", 1, createTasks(), dag));
    }

    @Test 
    void shouldPreserveWorkflowAfterOriginalDagChanges() {

        DAG dag = createDAG();

        WorkflowDefinition workflow = new WorkflowDefinition("workflow-1", "Customer Pipeline", 1, createTasks(), dag);

        dag.addNode(new DAGNode("task-4"));

        assertEquals(3, workflow.getTaskIds().size());
    }

    @Test 
    void shouldReturnImmutableTaskMap() {

        WorkflowDefinition workflow = new WorkflowDefinition("workflow-1", "Customer Pipeline", 1, createTasks(), createDAG());

        assertThrows(UnsupportedOperationException.class, () -> workflow.getTasks().put("task-4", new TaskDefinition("task-4", "Load Data")));
    }

    @Test 
    void shouldReturnTaskSuccessors() {

        WorkflowDefinition workflow = new WorkflowDefinition("workflow-1", "Customer Pipeline", 1, createTasks(), createDAG());
        
        assertEquals(Set.of("task-2", "task-3"), workflow.getSuccessors("task-1"));
    }
}
