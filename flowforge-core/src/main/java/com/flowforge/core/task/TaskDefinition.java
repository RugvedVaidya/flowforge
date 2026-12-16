package com.flowforge.core.task;

import java.util.Objects;

public final class TaskDefinition {
    
    private final String id;
    private final String name;

    public TaskDefinition(String id, String name) {

        if(id == null || id.isBlank()) {
            throw new IllegalArgumentException("Task id cannot be null or empty");
        }

        if(name == null || name.isBlank()) {
            throw new IllegalArgumentException("task name cannot be null or empty");
        }

        this.id = id;
        this.name = name;
    }  

    public String getId() {
        return id;
    }

    public String getName() {
        return name;
    } 

    @Override 
    public boolean equals(Object obj) {

        if(this == obj) {
            return true;
        }

        if(!(obj instanceof TaskDefinition other)) {
            return false;
        }

        return id.equals(other.id);
    }

    @Override 
    public int hashCode() {
        return Objects.hash(id);
    }

    @Override 
    public String toString() {
        return "TaskDefinition{" + "id='" + id + '\'' + '}';
    }
}
