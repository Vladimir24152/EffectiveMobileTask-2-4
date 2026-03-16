package org.neoflex;

import lombok.AllArgsConstructor;
import org.neoflex.task.Task;

import java.util.List;
import java.util.concurrent.Callable;


@AllArgsConstructor
public class Worker implements Callable<List<KeyValue>> {
    private Task<List<KeyValue>> task;

    @Override
    public List<KeyValue> call() {
        return task.justDoIt();
    }
}
