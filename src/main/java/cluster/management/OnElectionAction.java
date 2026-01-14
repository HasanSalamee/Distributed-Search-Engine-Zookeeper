package cluster.management;

import org.apache.zookeeper.KeeperException;
import com.sun.net.httpserver.HttpServer;
import cluster.search.SearchTask;

import java.io.File;
import java.io.IOException;
import java.io.OutputStream;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.URI;
import java.net.UnknownHostException;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.file.Files;
import java.util.*;
import java.util.concurrent.CompletableFuture;
import java.util.stream.Collectors;

public class OnElectionAction implements OnElectionCallback {

    private final ServiceRegistry serviceRegistry;
    private final int port;
    private HttpClient httpClient = null;

    public OnElectionAction(ServiceRegistry serviceRegistry, int port) {
        this.serviceRegistry = serviceRegistry;
        this.port = port;
        // أضفنا مهلة زمنية (Timeout) لتعزيز الأمن ومنع تعليق الموارد
        this.httpClient = HttpClient.newBuilder()
                .version(HttpClient.Version.HTTP_1_1)
                .connectTimeout(java.time.Duration.ofSeconds(5))
                .build();
    }

    @Override
    public void onElectedToBeLeader() {
        serviceRegistry.unregisterFromCluster();
        serviceRegistry.registerForUpdates();

        try {
            System.out.println("---- [Leader Log] ---- Attempting to start Leader API on port " + port);

            HttpServer leaderServer = HttpServer.create(new InetSocketAddress(port), 0);
            leaderServer.createContext("/search", exchange -> {
                System.out.println("---- [Leader Log] ---- Received a search request from browser!");

                String query = exchange.getRequestURI().getQuery();
                if (query == null || !query.contains("terms=")) {
                    String error = "Usage: /search?terms=word1,word2";
                    exchange.sendResponseHeaders(400, error.length());
                    exchange.getResponseBody().write(error.getBytes());
                    return;
                }

                List<String> terms = Arrays.asList(query.split("terms=")[1].split(","));

                try {
                    String finalResult = sendTasksToWorkers(terms);
                    exchange.sendResponseHeaders(200, finalResult.length());
                    try (OutputStream os = exchange.getResponseBody()) {
                        os.write(finalResult.getBytes());
                    }
                } catch (Exception e) {
                    e.printStackTrace();
                    String err = "Internal Error: " + e.getMessage();
                    exchange.sendResponseHeaders(500, err.length());
                    exchange.getResponseBody().write(err.getBytes());
                }
            });

            leaderServer.start();
            System.out.println("---- [Leader Log] ---- SUCCESS: Leader Search API is now LIVE on port " + port);

        } catch (IOException e) {
            System.err.println("---- [Leader Log] ---- FATAL ERROR: Could not start Leader Server. Port " + port + " is busy!");
            e.printStackTrace();
        }
    }

    @Override
    public void onWorker() {
        try {
            String currentServerAddress =
                    String.format("http://%s:%d", InetAddress.getLocalHost().getCanonicalHostName(), port);
            serviceRegistry.registerToCluster(currentServerAddress);
            startWorkerServer();
        } catch (InterruptedException | UnknownHostException | KeeperException e) {
            e.printStackTrace();
        }
    }

    public String sendTasksToWorkers(List<String> terms) throws InterruptedException, KeeperException {
        List<String> workers = serviceRegistry.getAllServiceAddresses();
        System.out.println("---- [Leader Log] ---- Found " + workers.size() + " workers in Service Registry.");

        if (workers.isEmpty()) {
            return "Error: No workers found in the registry.";
        }

        String queryString = String.join(",", terms);

        List<CompletableFuture<String>> futures = workers.stream()
                .map(address -> {
                    String url = address + "/search?terms=" + queryString;
                    System.out.println("---- [Leader Log] ---- Sending request to worker at: " + url);

                    HttpRequest request = HttpRequest.newBuilder().uri(URI.create(url)).build();

                    return httpClient.sendAsync(request, HttpResponse.BodyHandlers.ofString())
                            .thenApply(response -> {
                                System.out.println("---- [Leader Log] ---- Received detailed response from: " + address);
                                return "Worker [" + address + "] Files Data: " + response.body();
                            })
                            .exceptionally(e -> "Error from worker at " + address + ": " + e.getMessage());
                }).collect(Collectors.toList());

        CompletableFuture.allOf(futures.toArray(new CompletableFuture[0])).join();
        return futures.stream().map(CompletableFuture::join).collect(Collectors.joining("\n---\n"));
    }

    private void startWorkerServer() {
        try {
            HttpServer server = HttpServer.create(new InetSocketAddress(port), 0);

            // تعديل مسار البحث عند العامل ليحسب TF لكل ملف على حدة
            server.createContext("/search", exchange -> {
                String query = exchange.getRequestURI().getQuery();
                // استخراج الكلمات بعد "terms="
                List<String> terms = Arrays.asList(query.split("terms=")[1].split(","));

                File folder = new File("./" + port);
                // Map لتخزين النتائج: اسم الملف -> (الكلمة -> قيمتها الإحصائية)
                Map<String, Map<String, Double>> fileResultsMap = new HashMap<>();

                if (folder.exists() && folder.listFiles() != null) {
                    for (File file : folder.listFiles()) {
                        if (file.getName().endsWith(".txt")) {
                            try {
                                String content = Files.readString(file.toPath());
                                // استدعاء دالة الحساب لكل ملف بشكل منفصل
                                Map<String, Double> tfScores = SearchTask.calculateTF(terms, content);
                                fileResultsMap.put(file.getName(), tfScores);
                            } catch (IOException e) {
                                System.err.println("Error reading file: " + file.getName());
                            }
                        }
                    }
                }

                String response = fileResultsMap.toString();
                exchange.sendResponseHeaders(200, response.length());
                try (OutputStream os = exchange.getResponseBody()) {
                    os.write(response.getBytes());
                }
            });

            server.start();
            System.out.println("Worker HTTP Server started on port " + port);
        } catch (IOException e) {
            e.printStackTrace();
        }
    }
}