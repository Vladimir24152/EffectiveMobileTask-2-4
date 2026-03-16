package org.neoflex.task;

import lombok.AllArgsConstructor;
import org.neoflex.KeyValue;

import java.util.Arrays;
import java.util.List;

@AllArgsConstructor
public class TaskReduce extends Task<List<KeyValue>> {

    /** Содержимое временного файла для обработки */
    private String content;

    /**
     * Выполняет фазу Reduce:
     * 1. Разбивает содержимое временного файла на строки
     * 2. Извлекает ключи (слова) из каждой строки
     * 3. Удаляет дубликаты
     * 4. Возвращает список уникальных слов
     *
     * @return список уникальных слов из временного файла
     */

    private List<KeyValue> reduce(){
        String newLine = System.lineSeparator();
        List<KeyValue> countOfWords = Arrays.stream(content.split(newLine))
                .map(s -> {
                    String[] strings = s.split(": ");
                    return strings[0];
                })
                .filter(s -> !s.isEmpty())
                .distinct()
                .map(s -> new KeyValue(s,1))
                .toList();
        return countOfWords;
    }

    @Override
    public List<KeyValue> justDoIt() {
        return reduce();
    }
}
