import javax.servlet.annotation.WebServlet;
import javax.servlet.http.HttpServlet;
import javax.servlet.http.HttpServletRequest;
import javax.servlet.http.HttpServletResponse;
import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;

@WebServlet("/metrics")
public class AnalyticsServlet extends HttpServlet {
    private static final HttpClient CLIENT = HttpClient.newBuilder()
            .connectTimeout(Duration.ofSeconds(3)).build();
    private static final String BASE = System.getenv().getOrDefault("ANALYTICS_BASE_URL", "http://127.0.0.1:9091");

    protected void doGet(HttpServletRequest req, HttpServletResponse res) throws IOException {
        String query = req.getQueryString();
        forward("/metrics" + (query == null ? "" : "?" + query), res);
    }

    static void forward(String path, HttpServletResponse res) throws IOException {
        res.setContentType("application/json");
        res.setCharacterEncoding("UTF-8");
        try {
            HttpRequest request = HttpRequest.newBuilder(URI.create(BASE + path))
                    .timeout(Duration.ofSeconds(35)).GET().build();
            HttpResponse<String> upstream = CLIENT.send(request, HttpResponse.BodyHandlers.ofString());
            res.setStatus(upstream.statusCode());
            upstream.headers().firstValue("Retry-After").ifPresent(v -> res.setHeader("Retry-After", v));
            res.getWriter().write(upstream.body());
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            res.setStatus(503);
            res.getWriter().write("{\"error\":\"analytics interrupted\"}");
        } catch (IOException e) {
            res.setStatus(503);
            res.getWriter().write("{\"error\":\"analytics unavailable\"}");
        }
    }
}
