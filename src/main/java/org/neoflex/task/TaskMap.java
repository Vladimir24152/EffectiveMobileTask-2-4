    package org.neoflex.task;

    import lombok.AllArgsConstructor;
    import org.neoflex.KeyValue;

    import java.io.BufferedWriter;
    import java.io.File;
    import java.io.FileNotFoundException;
    import java.io.IOException;
    import java.nio.file.Files;
    import java.nio.file.Paths;
    import java.nio.file.StandardOpenOption;
    import java.util.Arrays;
    import java.util.List;
    import java.util.Map;
    import java.util.stream.Collectors;

    @AllArgsConstructor
    public class TaskMap extends Task<List<KeyValue>> {

        /** Количество временных файлов (бакетов) для распределения результатов */
        private Integer countOfReduceTask;

        /** Содержимое файла для обработки */
        private String content;

        /** Список временных файлов для синхронизации записи */
        private List<File> filesForMapTask;


        /**
         * Выполняет фазу Map:
         * 1. Разбивает текст на слова
         * 2. Создает пары ключ-значение (слово-1)
         * 3. Распределяет слова по бакетам на основе хеша ключа
         * 4. Записывает результаты в соответствующие временные файлы
         *
         * @return список всех найденных слов (с дубликатами)
         */
        public List<KeyValue> map() {
            List<KeyValue> words = Arrays.stream(content.split("\\W+"))
                    .map(String::toLowerCase)
                    .map(word -> new KeyValue(word,1))
                    .toList();

            Map<Integer,List<KeyValue>> sortWords = words.stream()
                    .collect(Collectors.groupingBy(
                            keyValue -> Math.abs(keyValue.getKey().hashCode()) % countOfReduceTask,
                            Collectors.toList()));

            String newLine = System.lineSeparator();

            try {
                Thread.sleep(1000);
            } catch (InterruptedException e) {
                throw new RuntimeException(e);
            }

            for (Map.Entry<Integer,List<KeyValue>> entry: sortWords.entrySet()){

                synchronized (filesForMapTask.get(entry.getKey())) {
                    try (BufferedWriter writer = Files.newBufferedWriter(Paths.get("reduceTasks/mr-" + entry.getKey() + ".txt"),
                            StandardOpenOption.APPEND)){
                        entry.getValue().stream()
                                .forEach(el -> {
                                    try {
                                        writer.write(el.getKey() + ": " + el.getValue() + newLine);
                                    } catch (IOException e) {
                                        throw new RuntimeException(e);
                                    }
                                });

                    } catch (FileNotFoundException e) {
                        throw new RuntimeException(e);
                    } catch (IOException e) {
                        throw new RuntimeException(e);
                    }
                }
            }

            return words;
        }

        @Override
        public List<KeyValue> justDoIt() {
            return map();
        }
    }
