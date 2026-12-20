
package com.flowforge.core.task;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.*;

public class TaskDefinitionTest {

    @Test
    void shouldCreateTaskDefinition() {

        TaskDefinition task = new TaskDefinition("task-1", "Extract Data");

        assertEquals("task-1", task.getId());
        assertEquals("Extract Data", task.getName());
    }

    @Test
    void shouldRejectNullTaskId() {

        assertThrows(IllegalArgumentException.class, () -> new TaskDefinition(null,"Extract Data"));
    }

    @Test
    void shouldRejectEmptyTaskId() {

        assertThrows(IllegalArgumentException.class, () -> new TaskDefinition(" ", "Extract Data"));
    }

    @Test
    void shouldRejectNullTaskName() {

        assertThrows(IllegalArgumentException.class, () -> new TaskDefinition("task-1", null));
    }

    @Test
    void shouldRejectEmptyTaskName() {

        assertThrows(IllegalArgumentException.class, () -> new TaskDefinition("task-1", " "));
    }

    @Test
    void shouldCompareTasksUsingId() {

        TaskDefinition task1 = new TaskDefinition("task-1", "Extract Data");
        TaskDefinition task2 = new TaskDefinition("task-1", "Download Data");

        assertEquals(task1, task2);
        assertEquals(task1.hashCode(), task2.hashCode());
    }

    @Test
    void shouldNotConsiderDifferentIdsEqual() {

        TaskDefinition task1 = new TaskDefinition("task-1", "Extract Data");
        TaskDefinition task2 = new TaskDefinition("task-2", "Extract Data");

        assertNotEquals(task1, task2);
    }
}
