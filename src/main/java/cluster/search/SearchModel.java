package cluster.search;
import java.io.*;
import java.util.*;

public class SearchModel {
    public static Map<String, Double> calculateTF(List<String> terms, String content) {
        Map<String, Double> tfMap = new HashMap<>();
        String[] words = content.split("\\W+");
        for (String term : terms) {
            double count = 0;
            for (String word : words) {
                if (word.equalsIgnoreCase(term)) count++;
            }
            tfMap.put(term, count / words.length);
        }
        return tfMap;
    }

    public static double calculateIDF(int totalDocs, int docsWithTerm) {
        return docsWithTerm == 0 ? 0 : Math.log10((double) totalDocs / docsWithTerm);
    }
}