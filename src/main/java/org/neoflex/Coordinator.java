package org.neoflex;

import lombok.AllArgsConstructor;
import lombok.NoArgsConstructor;
import org.neoflex.task.TaskMap;
import org.neoflex.task.TaskReduce;

import java.io.File;
import java.io.IOException;
import java.nio.file.Files;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;

@AllArgsConstructor
@NoArgsConstructor
public class Coordinator {
    /**Максимальное количество потоков для выполнения задач одновременно*/
    private final Integer countOfWorkers = 10;

    /**Количество бакетов(временных файлов) для подсчета слов*/
    private final Integer countOfReduceTask  = 16;

    /**Результат выполнения операций map*/
    private List<Future<List<KeyValue>>> mapResult = new ArrayList<>();

    /**Объекты класса File используемые worker'ами как монитор для поочередного внесения изменений*/
    private List<File> filesForMapTask = new ArrayList<>();

    /**Результат выполнения операций reduce*/
    private List<Future<List<KeyValue>>> reduceResult = new ArrayList<>();

    /**
     * Основной метод координатора, выполняющий полный цикл MapReduce:
     * 1. Создание директории для временных файлов
     * 2. Запуск задач Map для каждого входного файла
     * 3. Ожидание завершения всех Map задач
     * 4. Запуск задач Reduce для каждого временного файла
     * 5. Подсчет общего количества уникальных слов
     *
     * @param files список файлов для обработки
     * @return общее количество уникальных слов во всех файлах
     */
    public Long getCountOfWordToFiles(List<File> files){
        ExecutorService executor = Executors.newFixedThreadPool(countOfWorkers);

        createDirForTask("reduceTasks");

        for (File file: files) {
            mapResult.add(executor.submit(new Worker(new TaskMap(countOfReduceTask,getContent(file),filesForMapTask))));
        }

        for (Future<List<KeyValue>> future : mapResult) {
            try {
                future.get();
            } catch (Exception e) {
                e.printStackTrace();
            }
        }

        for (File file: filesForMapTask) {
            reduceResult.add(executor.submit(new Worker(new TaskReduce(getContent(file)))));
        }

        for (Future<List<KeyValue>> future : reduceResult) {
            try {
                future.get();
            } catch (Exception e) {
                e.printStackTrace();
            }
        }

        executor.shutdown();

        return reduceResult.stream()
                .flatMap(f -> {
                    try {
                        return f.get().stream();
                    } catch (InterruptedException e) {
                        throw new RuntimeException(e);
                    } catch (ExecutionException e) {
                        throw new RuntimeException(e);
                    }
                })
                .count();
    }

    /**
     * Читает содержимое файла в строку
     *
     * @param file файл для чтения
     * @return содержимое файла в виде строки или пустая строка в случае ошибки
     */
    private String getContent(File file){
        try {
            return Files.readString(file.toPath());
        } catch (IOException e) {
            e.printStackTrace();
            return "";
        }
    }

    /**
     * Создает директорию для временных файлов и инициализирует файлы для задач Reduce
     *
     * @param nameDir имя создаваемой директории
     * @throws RuntimeException если не удалось создать директорию или файлы
     */
    private void createDirForTask(String nameDir) {
        try {
            File reduceDir = new File(nameDir);

            if (reduceDir.exists()) {
                deleteDirectoryContents(reduceDir);
            } else {
                if (!reduceDir.mkdirs()) {
                    throw new IOException("Не удалось создать папку");
                }
            }

            for (int i = 0; i < countOfReduceTask; i++) {
                String fileName = "mr-" + i + ".txt";
                File file = new File(reduceDir, fileName);

                if (file.createNewFile()) {
                    filesForMapTask.add(file);
                }
            }
        } catch (IOException e) {
            throw new RuntimeException(e);
        }
    }

    /**
     * Удаляет все содержимое директории
     *
     * @param dir директория, содержимое которой нужно удалить
     */
    private void deleteDirectoryContents(File dir) {
        File[] files = dir.listFiles();
        if (files != null) {
            for (File file : files) {
                file.delete();
            }
        }
    }


}
