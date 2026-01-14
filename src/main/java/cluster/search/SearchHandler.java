package cluster.search;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpHandler;
import com.sun.net.httpserver.HttpServer;
import java.io.IOException;
import java.io.OutputStream;
import java.net.InetSocketAddress;

public class SearchHandler {
    private final int port;

    public SearchHandler(int port) {
        this.port = port;
    }

    public void startServer() {
        try {
            HttpServer server = HttpServer.create(new InetSocketAddress(port), 0);
            server.createContext("/search", (exchange) -> {
                String query = new String(exchange.getRequestBody().readAllBytes());
                System.out.println("Received query: " + query);

                String response = "TF_Results_For_" + query;

                exchange.sendResponseHeaders(200, response.length());
                OutputStream os = exchange.getResponseBody();
                os.write(response.getBytes());
                os.close();
            });
            server.start();
        } catch (IOException e) {
            e.printStackTrace();
        }
    }
}