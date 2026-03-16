package org.neoflex;

import java.io.File;
import java.util.List;

public class Main {
    public static void main(String[] args) {
        Coordinator coordinator = new Coordinator();
        List<File> files = List.of(
                new File("texts/text1.txt"),
                new File("texts/text2.txt"));
        Long countOfWords = coordinator.getCountOfWordToFiles(files);
        System.out.println(countOfWords);
    }
}