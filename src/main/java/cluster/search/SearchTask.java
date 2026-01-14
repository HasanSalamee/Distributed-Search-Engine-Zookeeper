package cluster.search;

import java.util.HashMap;
import java.util.List;
import java.util.Map;

public class SearchTask {
    public static Map<String, Double> calculateTF(List<String> terms, String documentContent) {
        Map<String, Double> tfResults = new HashMap<>();
        String[] words = documentContent.toLowerCase().split("\\W+");

        for (String term : terms) {
            double count = 0;
            for (String word : words) {
                if (word.equals(term.toLowerCase())) count++;
            }
            tfResults.put(term, words.length == 0 ? 0 : count / words.length);
        }
        return tfResults;
    }
}