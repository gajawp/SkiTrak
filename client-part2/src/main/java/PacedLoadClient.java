import java.io.IOException;
import java.net.ProxySelector;
import java.net.http.HttpClient;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

/** Generate rides as they are due. At most one request per sender is in flight. */
public final class PacedLoadClient {
    public static void main(String[] args) throws Exception {
        String base = args[0];
        int workers = Integer.parseInt(args[1]);
        int resorts = Integer.parseInt(args[2]);
        int season = Integer.parseInt(args[3]);
        int day = Integer.parseInt(args[4]);
        int events = Integer.getInteger("skitrak.totalSwipes");
        int rate = Integer.getInteger("skitrak.targetRate");
        if (events <= 0 || rate <= 0 || workers <= 0) {
            throw new IllegalArgumentException("Positive ride count, rate and worker count required.");
        }
        String hot = System.getProperty("skitrak.consumerStatsUrl");
        String db = System.getProperty("skitrak.analyticsStatusUrl");
        HttpClient client = HttpClient.newBuilder().version(HttpClient.Version.HTTP_1_1)
                .proxy(ProxySelector.of(null)).connectTimeout(Duration.ofSeconds(10)).build();
        List<LeaderboardSubscriber> subscribers = new ArrayList<>();
        List<CompletableFuture<?>> connections = new ArrayList<>();
        ExecutorService senders = Executors.newFixedThreadPool(workers);
        SwipeSender.Metrics metrics = new SwipeSender.Metrics();
        try {
            for (int resort = 1; resort <= resorts; resort++) {
                LeaderboardSubscriber sub = new LeaderboardSubscriber(client, base, resort, day);
                subscribers.add(sub);
                connections.add(sub.start());
            }
            CompletableFuture.allOf(connections.toArray(new CompletableFuture<?>[0])).get(30, TimeUnit.SECONDS);
            long hotBefore = LoadClient.readCount(client, hot, "uniqueSwipesProcessed");
            long dbBefore = LoadClient.readCount(client, db, "persistedTotal");
            AtomicInteger ticket = new AtomicInteger();
            long startMs = System.currentTimeMillis();
            long start = System.nanoTime();
            AtomicLong nextSlot = new AtomicLong(start);
            long spacing = TimeUnit.SECONDS.toNanos(1) / rate;
            List<Future<Void>> tasks = new ArrayList<>();
            System.out.println("Ingest start epoch ms: " + startMs);
            for (int w = 0; w < workers; w++) {
                tasks.add(senders.submit(() -> {
                    while (!Thread.currentThread().isInterrupted() && ticket.getAndIncrement() < events) {
                        // After a long stall, discard all but 10 ms of missed scheduling slots.
                        long earliest = System.nanoTime() - TimeUnit.MILLISECONDS.toNanos(10);
                        long next = nextSlot.updateAndGet(previous -> Math.max(previous, earliest) + spacing);
                        TimeUnit.NANOSECONDS.sleep(next - spacing - System.nanoTime());
                        SwipeEvent ride = SwipeGenerator.randomEvent(ThreadLocalRandom.current(), resorts, season, day);
                        SwipeSender.sendWithRetries(client, base, ride, metrics, null);
                    }
                    return null;
                }));
            }
            for (Future<Void> task : tasks) {
                task.get();
            }
            double elapsed = (System.nanoTime() - start) / 1.0e9;
            System.out.printf(Locale.ROOT, "Ingest runtime: %.6f seconds%n", elapsed);
            System.out.println("Successful swipes: " + metrics.getSuccessful());
            System.out.println("Retry attempts: " + metrics.getRetries());
            if (metrics.getSuccessful() != events || metrics.getFailed() != 0) {
                throw new IllegalStateException("One or more paced rides did not receive HTTP 201.");
            }
            LoadClient.awaitConsumer(client, hot, "uniqueSwipesProcessed", hotBefore, events);
            LoadClient.awaitConsumer(client, db, "persistedTotal", dbBefore, events);
            String query = base + "/metrics?skierID=1&resortID=1&n=100&seasonID=" + season
                    + "&dayID=" + day + "&startTime=" + Instant.ofEpochMilli(startMs) + "&endTime=" + Instant.now();
            try {
                String json = LoadClient.getJson(client, query, 90);
                System.out.println("GET /metrics -> 200");
                System.out.println(json);
            } catch (IOException | IllegalStateException error) {
                // Count reconciliation above remains valid if the final reporting query is unavailable.
                System.out.println("Metrics query failed: " + error.getMessage());
                System.out.println("Metrics URL: " + query);
            }
        } finally {
            senders.shutdownNow();
            for (LeaderboardSubscriber sub : subscribers) {
                sub.close();
            }
        }
    }
}
