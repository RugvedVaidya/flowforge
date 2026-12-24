package com.flowforge.core.workflow;

import com.flowforge.core.dag.DAG;
import com.flowforge.core.dag.DAGValidator;
import com.flowforge.core.task.TaskDefinition;

import java.util.*;

public final class WorkflowDefinition {
    
    private final String id;
    private final String name;
    private final int version; 

    private final Map<String, TaskDefinition> tasks;
    private final Map<String, Set<String>> dependencies; 

    public WorkflowDefinition(
        String id,
        String name,
        int version,
        Map<String, TaskDefinition> tasks,
        DAG dag
    ) {

        if(id == null || id.isBlank()){
            throw new IllegalArgumentException("workflow id cannot be null or empty");
        }

        if(name == null || name.isBlank()) {
            throw new IllegalArgumentException("workflow name cannot be null or empty");
        }
        
        if(version < 1) {
            throw new IllegalArgumentException("workflow version must be greater than 1");
        }

        Objects.requireNonNull(tasks, "Tasks cannot be null");
        Objects.requireNonNull(dag, "DAG cannot be null");

        new DAGValidator().validate(dag);

        if(!tasks.keySet().equals(dag.getNodeIds())) {
            throw new IllegalArgumentException("task ids must exactly match DAG node ids");
        }

        for(Map.Entry<String, TaskDefinition> entry : tasks.entrySet()) {

            if(entry.getValue() == null) {
                throw new IllegalArgumentException("task definition cannot be null");
            }

            if(!entry.getKey().equals(entry.getValue().getId())){
                throw new IllegalArgumentException("task map key must match task id");
            }
        }

        this.id = id;
        this.name = name;
        this.version = version;
        this.tasks = Collections.unmodifiableMap(new LinkedHashMap<>(tasks));

        Map<String, Set<String>> dependencySnapshot = new LinkedHashMap<>(); 

        for(String taskId : dag.getNodeIds()) {
            
            Set<String> successors = new LinkedHashSet<>(dag.getNeighbors(taskId));
            dependencySnapshot.put(taskId, Collections.unmodifiableSet(successors));
        }

        this.dependencies = Collections.unmodifiableMap(dependencySnapshot);
    }

    public String getId() {
        return id;
    }

    public String getName() {
        return name;
    }

    public int getVersion() {
        return version;
    }

    public Map<String, TaskDefinition> getTasks() {
        return tasks;
    }

    public TaskDefinition getTask(String taskId) {
        return tasks.get(taskId);
    }

    public Set<String> getTaskIds() {
        return tasks.keySet();
    }

    public Set<String> getSuccessors(String taskId) {

        if(!dependencies.containsKey(taskId)) {
            throw new IllegalArgumentException("task does not exist: " + taskId);
        }

        return dependencies.get(taskId);
    }

    public Set<String> getPredecessors(String taskId) {

        if(!tasks.containsKey(taskId)) {
            throw new IllegalArgumentException("task does not exists : " + taskId);
        }

        Set<String> predecessors = new LinkedHashSet<>();

        for(Map.Entry<String, Set<String>> entry : dependencies.entrySet()) {
            
            if(entry.getValue().contains(taskId)) {
                predecessors.add(entry.getKey());
            }
        }

        return Collections.unmodifiableSet(predecessors);
    }
}
