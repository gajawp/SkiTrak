import java.net.URI;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.util.regex.Pattern;
import java.util.regex.Matcher;
import java.net.http.HttpClient;
import java.nio.file.Path;
import java.nio.file.Files;
import java.time.Instant;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.net.ProxySelector;

public final class LoadClient {

    private static final int TOTAL_SWIPES =
            Integer.getInteger("skitrak.totalSwipes", 500_000);
    private static final int WARMUP_THREADS = 32;
    private static final int WARMUP_SWIPES =
            Integer.getInteger("skitrak.warmupSwipes", 32_000);

    public static void main(String[] args) throws Exception {
        if (TOTAL_SWIPES <= 0
                || WARMUP_SWIPES <= 0
                || WARMUP_SWIPES >= TOTAL_SWIPES) {
            throw new IllegalArgumentException(
                    "Require 0 < warmup swipes < total swipes");
        }
        String baseUrl = args.length > 0
                ? args[0]
                : "http://localhost:8080/ski-servlet";

        int mainThreads = args.length > 1
                ? Integer.parseInt(args[1]) : 32;

        int resortCount = args.length > 2
                ? Integer.parseInt(args[2]) : 10;

        int seasonID = args.length > 3
                ? Integer.parseInt(args[3]) : 2026;

        int dayID = args.length > 4
                ? Integer.parseInt(args[4]) : 1;

        if (mainThreads <= 0 || resortCount <= 0
                || seasonID <= 0 || dayID <= 0) {
            throw new IllegalArgumentException(
                    "Thread count, resort count, season, and day must be positive");
        }

        System.out.println("=== SkiTrak Client Part 2 ===");
        System.out.println("Target: " + baseUrl);
        System.out.println("Total swipes: " + TOTAL_SWIPES);
        System.out.println("Warmup threads: " + WARMUP_THREADS);
        System.out.println("Main threads: " + mainThreads);
        System.out.println("Resorts / subscribers: " + resortCount);

        long programStart = System.nanoTime();

        HttpClient client = HttpClient.newBuilder()
                .proxy(ProxySelector.of(null))
                .connectTimeout(Duration.ofSeconds(10))
                .version(HttpClient.Version.HTTP_1_1)
                .build();

        BlockingQueue<SwipeEvent> queue =
                new ArrayBlockingQueue<>(TOTAL_SWIPES);

        // Generate all events before sending so senders never
        // wait for generation.
        long generationStart = System.nanoTime();

        SwipeGenerator generator = new SwipeGenerator(
                queue, TOTAL_SWIPES, resortCount, seasonID, dayID);

        Thread generatorThread = new Thread(generator, "swipe-generator");
        generatorThread.start();
        generatorThread.join();
        generator.checkCompleted();

        double generationSeconds = secondsSince(generationStart);

        System.out.printf(
                "%nGenerated %,d swipes in %.3f seconds%n",
                generator.getGeneratedCount(), generationSeconds);

        List<LeaderboardSubscriber> subscribers = new ArrayList<>();
        List<CompletableFuture<?>> connectionFutures = new ArrayList<>();

        SwipeSender.Metrics warmupMetrics = new SwipeSender.Metrics();
        SwipeSender.Metrics mainMetrics = new SwipeSender.Metrics();
        PerformanceMetrics performanceMetrics = new PerformanceMetrics();

        String hotStatus = System.getProperty("skitrak.consumerStatsUrl", "http://127.0.0.1:19090/stats");
        String analyticsStatus = System.getProperty("skitrak.analyticsStatusUrl");
        long ingestStartMillis;
        double warmupSeconds;
        double mainSeconds;
        double ingestSeconds;
        String completionError = null;

        try {
            System.out.println("Connecting leaderboard subscribers...");

            for (int resort = 1; resort <= resortCount; resort++) {
                LeaderboardSubscriber subscriber =
                        new LeaderboardSubscriber(client, baseUrl, resort, dayID);

                subscribers.add(subscriber);
                connectionFutures.add(subscriber.start());
            }

            // Establish every initial subscription before ingest begins.
            CompletableFuture.allOf(
                            connectionFutures.toArray(new CompletableFuture<?>[0]))
                    .get(20, TimeUnit.SECONDS);

            System.out.println("All leaderboard subscribers connected.");

            long consumerBaseline = readCount(client, hotStatus, "uniqueSwipesProcessed");
            long analyticsBaseline = analyticsStatus == null ? 0 : readCount(client, analyticsStatus, "persistedTotal");
            System.out.println("Consumer baseline: " + consumerBaseline);

            ingestStartMillis = System.currentTimeMillis();
            long ingestStart = System.nanoTime();

            System.out.printf(
                    "%nStarting warmup: %d threads, %,d swipes%n",
                    WARMUP_THREADS, WARMUP_SWIPES);

            warmupSeconds = runPhase(
                    "warmup",
                    client,
                    queue,
                    baseUrl,
                    WARMUP_THREADS,
                    WARMUP_SWIPES,
                    warmupMetrics,
                    performanceMetrics);

            System.out.printf(
                    "Warmup complete: %.3f seconds%n", warmupSeconds);

            int mainSwipes = TOTAL_SWIPES - WARMUP_SWIPES;

            System.out.printf(
                    "%nStarting main phase: %d threads, %,d swipes%n",
                    mainThreads, mainSwipes);

            mainSeconds = runPhase(
                    "main",
                    client,
                    queue,
                    baseUrl,
                    mainThreads,
                    mainSwipes,
                    mainMetrics,
                    performanceMetrics);

            ingestSeconds = secondsSince(ingestStart);

            long accepted = warmupMetrics.getSuccessful() + mainMetrics.getSuccessful();
            long failedCount = warmupMetrics.getFailed() + mainMetrics.getFailed();
            if (failedCount != 0) {
                completionError = "HTTP failures occurred; uncertain events require reconciliation";
            } else {
                try {
                    awaitConsumer(client, hotStatus, "uniqueSwipesProcessed", consumerBaseline, accepted);
                    if (analyticsStatus != null) {
                        awaitConsumer(client, analyticsStatus, "persistedTotal", analyticsBaseline, accepted);
                    }
                } catch (InterruptedException error) {
                    Thread.currentThread().interrupt();
                    throw error;
                } catch (Exception error) {
                    completionError = "Consumer completion check failed: " + error.getMessage();
                }
            }

        } finally {
            for (LeaderboardSubscriber subscriber : subscribers) {
                subscriber.close();
            }
        }

        // Includes setup, ingest, and consumer drain; excludes reporting and CSV export.
        double totalSeconds = secondsSince(programStart);

        printPhase("Warmup", warmupMetrics, warmupSeconds);
        printPhase("Main", mainMetrics, mainSeconds);

        long successful = warmupMetrics.getSuccessful()
                + mainMetrics.getSuccessful();

        long failed = warmupMetrics.getFailed()
                + mainMetrics.getFailed();

        long attempts = warmupMetrics.getHttpAttempts()
                + mainMetrics.getHttpAttempts();

        long retries = warmupMetrics.getRetries()
                + mainMetrics.getRetries();

        long underflows = warmupMetrics.getQueueUnderflows()
                + mainMetrics.getQueueUnderflows();

        System.out.println("\n=== Overall Ingest Results ===");
        System.out.printf("Successful swipes: %,d%n", successful);
        System.out.printf("Failed swipes: %,d%n", failed);
        System.out.printf("HTTP attempts: %,d%n", attempts);
        System.out.printf("Retry attempts: %,d%n", retries);
        System.out.printf("Queue underflows: %,d%n", underflows);
        System.out.printf("Events left in queue: %,d%n", queue.size());
        System.out.printf("Generation time: %.3f seconds%n",
                generationSeconds);
        System.out.printf("Warmup time: %.3f seconds%n", warmupSeconds);
        System.out.printf("Main phase time: %.3f seconds%n", mainSeconds);
        System.out.printf("Ingest runtime: %.3f seconds%n", ingestSeconds);
        System.out.printf(
                "Wall-clock runtime before reporting/export: %.3f seconds%n",
                totalSeconds);

        System.out.printf(
                "Ingest throughput, including warmup: %,.2f swipes/sec%n",
                successful / ingestSeconds);

        System.out.printf(
                "Throughput including setup and consumer wait: %,.2f swipes/sec%n",
                successful / totalSeconds);

        System.out.println(
                "HTTP: one shared HttpClient; connections reused internally.");
        System.out.println(
                "Physical HTTP connection counts: not exposed by this client API.");

        printSubscribers(subscribers);
        performanceMetrics.printSummary(ingestSeconds);

        String runName = "part2-" + mainThreads + "threads-"
                + System.currentTimeMillis();

        Path resultsDirectory = Path.of("..", "results", runName);
        Path swipeCsv = resultsDirectory.resolve("swipes.csv");
        Path throughputCsv = resultsDirectory.resolve("throughput.csv");

        performanceMetrics.writeCsv(swipeCsv);

        performanceMetrics.writeThroughputCsv(
                throughputCsv,
                ingestStartMillis,
                ingestSeconds);

        System.out.println("\n=== Saved Results ===");
        System.out.println("Swipe CSV: "
                + swipeCsv.toAbsolutePath().normalize());
        System.out.println("Throughput CSV: "
                + throughputCsv.toAbsolutePath().normalize());

        if (successful + failed != TOTAL_SWIPES
                || underflows != 0 || !queue.isEmpty()) {
            throw new IllegalStateException(
                    "Incomplete run: swipe accounting does not match "
                            + TOTAL_SWIPES);
        }

        if (completionError != null) {
            throw new IllegalStateException(completionError);
        }

        if (analyticsStatus != null) {
            String url = baseUrl + "/metrics?resortID=1&skierID=1&n=100&seasonID=" + seasonID
                    + "&dayID=" + dayID + "&startTime=" + Instant.ofEpochMilli(ingestStartMillis)
                    + "&endTime=" + Instant.now();
            String json = getJson(client, url, 60);
            Files.writeString(resultsDirectory.resolve("metrics.json"), json);
            System.out.println("GET /metrics -> 200");
            System.out.println(json);
        }

        System.out.printf(
                "%nRUN COMPLETE: All %,d swipes accounted for; consumer count verified.%n",
                TOTAL_SWIPES);
    }

    private static double runPhase(
            String phase,
            HttpClient client,
            BlockingQueue<SwipeEvent> queue,
            String baseUrl,
            int threadCount,
            int swipeCount,
            SwipeSender.Metrics metrics,
            PerformanceMetrics performanceMetrics)
            throws InterruptedException {

        Thread[] workers = new Thread[threadCount];

        int perThread = swipeCount / threadCount;
        int remainder = swipeCount % threadCount;

        for (int i = 0; i < threadCount; i++) {
            int assignedSwipes = perThread + (i < remainder ? 1 : 0);

            if (assignedSwipes > 0) {
                workers[i] = new Thread(
                        new SwipeSender(
                                client,
                                queue,
                                baseUrl,
                                assignedSwipes,
                                metrics,
                                performanceMetrics),
                        phase + "-sender-" + (i + 1));
            }
        }

        long start = System.nanoTime();

        try {
            for (Thread worker : workers) {
                if (worker != null) {
                    worker.start();
                }
            }

            for (Thread worker : workers) {
                if (worker != null) {
                    worker.join();
                }
            }

        } catch (InterruptedException error) {
            for (Thread worker : workers) {
                if (worker != null) {
                    worker.interrupt();
                }
            }

            // Finish cleanup even if another interrupt arrives.
            for (Thread worker : workers) {
                if (worker == null) {
                    continue;
                }

                while (worker.isAlive()) {
                    try {
                        worker.join();
                    } catch (InterruptedException ignored) {
                        // Restore interrupt status after cleanup.
                    }
                }
            }

            Thread.currentThread().interrupt();
            throw error;
        }

        return secondsSince(start);
    }

    private static void printPhase(
            String name,
            SwipeSender.Metrics metrics,
            double seconds) {

        System.out.println("\n=== " + name + " Results ===");
        System.out.printf("Successful swipes: %,d%n",
                metrics.getSuccessful());
        System.out.printf("Failed swipes: %,d%n", metrics.getFailed());
        System.out.printf("HTTP attempts: %,d%n",
                metrics.getHttpAttempts());
        System.out.printf("Retries: %,d%n", metrics.getRetries());
        System.out.printf("Non-201 responses: %,d%n",
                metrics.getNon201Responses());
        System.out.printf("I/O errors: %,d%n", metrics.getIoErrors());
        System.out.printf("Runtime: %.3f seconds%n", seconds);
        System.out.printf("Throughput: %,.2f swipes/sec%n",
                metrics.getSuccessful() / seconds);
    }

    private static void printSubscribers(
            List<LeaderboardSubscriber> subscribers) {

        System.out.println("\n=== WebSocket Results ===");

        long totalUpdates = 0;
        long totalConnections = 0;
        long totalReconnections = 0;


        for (LeaderboardSubscriber subscriber : subscribers) {
            totalUpdates += subscriber.getUpdates();
            totalConnections += subscriber.getConnections();
            totalReconnections += subscriber.getReconnections();


            double[] connectionTimes =
                    subscriber.getConnectionTimesMs();

            System.out.printf(
                    "Resort %d: updates=%,d, connections=%d, "
                            + "reconnections=%d, connection failures=%d, "
                            + "invalid messages=%d%n",
                    subscriber.getResortID(),
                    subscriber.getUpdates(),
                    subscriber.getConnections(),
                    subscriber.getReconnections(),
                    subscriber.getConnectionFailures(),
                    subscriber.getInvalidMessages());

            if (connectionTimes.length > 0) {
                System.out.printf(
                        "  Initial connection establishment: %.3f ms%n",
                        connectionTimes[0]);
            }
        }

        System.out.printf("Total leaderboard updates: %,d%n",
                totalUpdates);
        System.out.printf("Total WebSocket connections: %,d%n",
                totalConnections);
        System.out.printf("Total WebSocket reconnections: %,d%n",
                totalReconnections);

        System.out.println(
                "WebSocket latency not measured: requires correlated timing.");
        System.out.println(
                "Consumer count verification does not verify final WebSocket delivery.");
    }

    // Requires no concurrent producers and no pre-existing processing backlog.
    static void awaitConsumer(HttpClient client, String url, String field, long baseline, long accepted)
            throws Exception {
        long expected = Math.addExact(baseline, accepted);
        long timeoutSeconds = Long.getLong("skitrak.drainTimeoutSeconds", 300L);
        if (timeoutSeconds <= 0 || timeoutSeconds > 86400) {
            throw new IllegalArgumentException("Drain timeout must be 1..86400 seconds");
        }
        long start = System.nanoTime();
        long timeoutNanos = TimeUnit.SECONDS.toNanos(timeoutSeconds);
        while (true) {
            long processed = readCount(client, url, field);
            if (processed == expected) {
                System.out.printf(
                        "Consumer caught up: %,d events; drain wait %.3f seconds%n",
                        processed, secondsSince(start));
                return;
            }
            if (processed < baseline || processed > expected) {
                throw new IllegalStateException(
                        "Unexpected consumer count " + processed + "; expected " + expected);
            }
            if (System.nanoTime() - start >= timeoutNanos) {
                throw new IllegalStateException(
                        "Timed out: processed " + processed + "; expected " + expected);
            }
            Thread.sleep(500);
        }
    }

    static String getJson(HttpClient client, String url, int timeout) throws Exception {
        HttpRequest request = HttpRequest.newBuilder(URI.create(url))
                .timeout(Duration.ofSeconds(timeout)).GET().build();
        HttpResponse<String> response = client.send(request, HttpResponse.BodyHandlers.ofString());
        if (response.statusCode() != 200) {
            throw new IllegalStateException("GET " + url + " returned " + response.statusCode());
        }
        return response.body();
    }

    static long readCount(HttpClient client, String url, String field) throws Exception {
        Matcher match = Pattern.compile("\"" + Pattern.quote(field) + "\"\\s*:\\s*(\\d+)")
                .matcher(getJson(client, url, 5));
        if (!match.find()) {
            throw new IllegalStateException("Missing " + field);
        }
        return Long.parseLong(match.group(1));
    }

    private static double secondsSince(long startNanos) {
        return (System.nanoTime() - startNanos) / 1_000_000_000.0;
    }
}