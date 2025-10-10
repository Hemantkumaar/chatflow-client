package com.chatflow.client;

import java.io.FileWriter;
import java.io.IOException;
import java.net.URI;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;

public class LoadTestClient {

    private static final String SERVER_URL = "ws://44.246.196.224:8080/chat/";
    private static final int TOTAL_MESSAGES = 500_000;
    private static final int WARMUP_THREADS = 32;
    private static final int WARMUP_MESSAGES_PER_THREAD = 1000;
    private static final int WARMUP_TOTAL = WARMUP_THREADS * WARMUP_MESSAGES_PER_THREAD;
    private static final int MAIN_PHASE_MESSAGES = TOTAL_MESSAGES - WARMUP_TOTAL;

    private final AtomicInteger successCount = new AtomicInteger(0);
    private final AtomicInteger failCount = new AtomicInteger(0);
    private final BlockingQueue<WebSocketClientWorker.MetricData> metricsQueue = new LinkedBlockingQueue<>();
    private final boolean collectMetrics;

    public LoadTestClient(boolean collectMetrics) {
        this.collectMetrics = collectMetrics;
    }

    public static void main(String[] args) throws Exception {
        System.out.println("=== ChatFlow Load Test Client ===\n");

        System.out.println("Starting PART 1: Basic Load Test");
        LoadTestClient part1 = new LoadTestClient(false);
        part1.runLoadTest();

        System.out.println("\n\n");

        System.out.println("Starting PART 2: Detailed Performance Analysis");
        LoadTestClient part2 = new LoadTestClient(true);
        part2.runLoadTest();
        part2.generateDetailedAnalysis();
    }

    public void runLoadTest() throws Exception {
        long startTime = System.currentTimeMillis();

        MessageGenerator generator = new MessageGenerator(TOTAL_MESSAGES);
        Thread generatorThread = new Thread(generator, "MessageGenerator");
        generatorThread.start();
        System.out.println("Message generator started...\n");

        Thread.sleep(2000);

        System.out.println("=== WARMUP PHASE ===");
        System.out.println("Threads: " + WARMUP_THREADS);
        System.out.println("Messages per thread: " + WARMUP_MESSAGES_PER_THREAD);
        System.out.println("Total warmup messages: " + WARMUP_TOTAL);

        long warmupStart = System.currentTimeMillis();
        runPhase(generator.getMessageQueue(), WARMUP_THREADS, WARMUP_MESSAGES_PER_THREAD);
        long warmupEnd = System.currentTimeMillis();

        double warmupTime = (warmupEnd - warmupStart) / 1000.0;
        double warmupThroughput = WARMUP_TOTAL / warmupTime;

        System.out.println("Warmup completed in " + String.format("%.2f", warmupTime) + " seconds");
        System.out.println("Warmup throughput: " + String.format("%.2f", warmupThroughput) + " msg/sec\n");

        System.out.println("=== MAIN PHASE ===");
        int mainThreads = 64;
        int messagesPerThread = MAIN_PHASE_MESSAGES / mainThreads;

        System.out.println("Threads: " + mainThreads);
        System.out.println("Messages per thread: ~" + messagesPerThread);
        System.out.println("Total main phase messages: " + MAIN_PHASE_MESSAGES);

        long mainStart = System.currentTimeMillis();
        runPhase(generator.getMessageQueue(), mainThreads, messagesPerThread);
        long mainEnd = System.currentTimeMillis();

        double mainTime = (mainEnd - mainStart) / 1000.0;
        double mainThroughput = MAIN_PHASE_MESSAGES / mainTime;

        System.out.println("Main phase completed in " + String.format("%.2f", mainTime) + " seconds");
        System.out.println("Main phase throughput: " + String.format("%.2f", mainThroughput) + " msg/sec\n");

        long endTime = System.currentTimeMillis();
        double totalTime = (endTime - startTime) / 1000.0;
        double overallThroughput = TOTAL_MESSAGES / totalTime;

        System.out.println("\n=== FINAL RESULTS ===");
        System.out.println("Total messages sent: " + TOTAL_MESSAGES);
        System.out.println("Successful messages: " + successCount.get());
        System.out.println("Failed messages: " + failCount.get());
        System.out.println("Total runtime: " + String.format("%.2f", totalTime) + " seconds");
        System.out.println("Overall throughput: " + String.format("%.2f", overallThroughput) + " messages/second");
        System.out.println("Connection statistics: " + (WARMUP_THREADS + mainThreads) + " total connections");

        generatorThread.interrupt();
    }

    private void runPhase(BlockingQueue<ChatMessage> messageQueue, int numThreads, int messagesPerThread) throws Exception {
        CountDownLatch latch = new CountDownLatch(numThreads);
        CountDownLatch connectionLatch = new CountDownLatch(numThreads);
        List<WebSocketClientWorker> workers = new ArrayList<>();

        for (int i = 0; i < numThreads; i++) {
            int roomId = (i % 20) + 1;
            URI serverUri = new URI(SERVER_URL + roomId);

            WebSocketClientWorker worker = new WebSocketClientWorker(
                    serverUri, messageQueue, messagesPerThread, successCount, failCount,
                    latch, metricsQueue, collectMetrics, connectionLatch
            );

            workers.add(worker);
            worker.connect();
            Thread.sleep(50);
        }

        System.out.println("Waiting for connections to establish...");
        boolean allConnected = connectionLatch.await(30, TimeUnit.SECONDS);

        if (!allConnected) {
            System.err.println("WARNING: Not all connections established!");
        } else {
            System.out.println("All connections established. Starting message transmission...");
        }

        latch.await(10, TimeUnit.MINUTES);
        Thread.sleep(3000);

        for (WebSocketClientWorker worker : workers) {
            if (worker.isOpen()) {
                worker.close();
            }
        }
    }

    private void generateDetailedAnalysis() throws IOException {
        System.out.println("\n=== DETAILED PERFORMANCE ANALYSIS ===\n");

        List<WebSocketClientWorker.MetricData> metrics = new ArrayList<>(metricsQueue);

        if (metrics.isEmpty()) {
            System.out.println("No metrics collected!");
            return;
        }

        writeMetricsToCSV(metrics);

        List<Long> latencies = new ArrayList<>();
        Map<String, Integer> messageTypeCount = new HashMap<>();
        Map<Integer, Integer> roomMessageCount = new HashMap<>();

        for (WebSocketClientWorker.MetricData metric : metrics) {
            latencies.add(metric.latency);
            messageTypeCount.merge(metric.messageType, 1, Integer::sum);
            roomMessageCount.merge(metric.roomId, 1, Integer::sum);
        }

        Collections.sort(latencies);

        double mean = latencies.stream().mapToLong(Long::longValue).average().orElse(0);
        long median = latencies.get(latencies.size() / 2);
        long p95 = latencies.get((int) (latencies.size() * 0.95));
        long p99 = latencies.get((int) (latencies.size() * 0.99));
        long min = latencies.get(0);
        long max = latencies.get(latencies.size() - 1);

        System.out.println("Response Time Statistics:");
        System.out.println("  Mean: " + String.format("%.2f", mean) + " ms");
        System.out.println("  Median: " + median + " ms");
        System.out.println("  95th percentile: " + p95 + " ms");
        System.out.println("  99th percentile: " + p99 + " ms");
        System.out.println("  Min: " + min + " ms");
        System.out.println("  Max: " + max + " ms");

        System.out.println("\nMessage Type Distribution:");
        messageTypeCount.forEach((type, count) ->
                System.out.println("  " + type + ": " + count + " messages"));

        System.out.println("\nThroughput per Room:");
        roomMessageCount.forEach((room, count) ->
                System.out.println("  Room " + room + ": " + count + " messages"));

        generateThroughputChart(metrics);

        System.out.println("\nMetrics saved to: metrics.csv");
        System.out.println("Throughput chart saved to: throughput_chart.txt");
    }

    private void writeMetricsToCSV(List<WebSocketClientWorker.MetricData> metrics) throws IOException {
        try (FileWriter writer = new FileWriter("metrics.csv")) {
            writer.write("timestamp,messageType,latency,statusCode,roomId\n");
            for (WebSocketClientWorker.MetricData metric : metrics) {
                writer.write(String.format("%d,%s,%d,%d,%d\n",
                        metric.timestamp, metric.messageType, metric.latency,
                        metric.statusCode, metric.roomId));
            }
        }
    }

    private void generateThroughputChart(List<WebSocketClientWorker.MetricData> metrics) throws IOException {
        Map<Long, Integer> throughputByTime = new TreeMap<>();
        long minTime = metrics.stream().mapToLong(m -> m.timestamp).min().orElse(0);

        for (WebSocketClientWorker.MetricData metric : metrics) {
            long bucket = ((metric.timestamp - minTime) / 10000) * 10;
            throughputByTime.merge(bucket, 1, Integer::sum);
        }

        try (FileWriter writer = new FileWriter("throughput_chart.txt")) {
            writer.write("=== THROUGHPUT OVER TIME (messages per 10 seconds) ===\n\n");
            int maxThroughput = throughputByTime.values().stream().max(Integer::compare).orElse(0);

            for (Map.Entry<Long, Integer> entry : throughputByTime.entrySet()) {
                long seconds = entry.getKey();
                int count = entry.getValue();
                int barLength = (int) ((count / (double) maxThroughput) * 50);
                writer.write(String.format("%3ds: %s %d msg/s\n", seconds, "█".repeat(Math.max(0, barLength)), count / 10));
            }
        }

        System.out.println("\n" + "=".repeat(60));
        System.out.println("THROUGHPUT CHART (messages per second)");
        System.out.println("=".repeat(60));

        int maxThroughput = throughputByTime.values().stream().max(Integer::compare).orElse(0);
        for (Map.Entry<Long, Integer> entry : throughputByTime.entrySet()) {
            long seconds = entry.getKey();
            int count = entry.getValue();
            int barLength = (int) ((count / (double) maxThroughput) * 40);
            System.out.printf("%3ds: %s %d msg/s\n", seconds, "█".repeat(Math.max(0, barLength)), count / 10);
        }
    }
}