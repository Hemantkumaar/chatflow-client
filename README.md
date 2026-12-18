# ChatFlow Load-Test Client

A multithreaded Java client that load-tests the [ChatFlow WebSocket server](https://github.com/Hemantkumaar/chatflow-server). It sends 500,000 chat messages over 96 concurrent WebSocket connections and records the latency of every response.

## Results

Run against ChatFlow Server on AWS EC2. The raw data is in [`metrics.csv`](metrics.csv), with one row per message.

| Metric | Result |
| --- | --- |
| Messages sent | 500,000 |
| Concurrent connections | 96 across 20 chat rooms |
| Sustained throughput | ~1,700 msg/sec (peak 10-second window: 1,765 msg/sec) |
| Average throughput, whole run | ~1,500 msg/sec over 331 seconds |
| Latency p50 / p95 / p99 | 35 / 56 / 79 ms |
| Message mix | 90% TEXT, 5% JOIN, 5% LEAVE |

Throughput over the run, from [`throughput_chart.txt`](throughput_chart.txt). It climbs during warm-up, holds near 1,700 msg/sec, and drops off as the last threads finish:

```
  0s: ███████████████████████ 841 msg/s
 50s: ████████████████████████████████████████████████ 1738 msg/s
150s: ████████████████████████████████████████████████ 1755 msg/s
270s: ████████████████████████████████████████████████ 1765 msg/s
320s: ████████████ 449 msg/s
```

## How it works

```
MessageGenerator ──▶ BlockingQueue (10,000 cap) ──▶ 96 × WebSocketClientWorker ──▶ ChatFlow Server
 (producer thread)                                    (send → wait for ack →
                                                       record latency)
```

1. **`MessageGenerator`** runs in its own thread and fills a bounded `BlockingQueue` with random valid messages. The bound stops it from running far ahead of the senders.
2. **Warm-up phase:** 32 connections send 1,000 messages each, so the server's JVM has time to warm up.
3. **Main phase:** 64 connections send the remaining ~468,000 messages.
4. **`WebSocketClientWorker`** sends one message, waits up to 5 seconds for the server's reply using a `Semaphore`, and records the round-trip time. A missing or error reply counts as a failure.
5. **`LoadTestClient`** waits for every worker with `CountDownLatch`es, then computes the mean, median, p95, p99, per-room and per-type counts. It writes `metrics.csv` and `throughput_chart.txt`.

## Run it

Requires Java 11+ and Maven, and a running [ChatFlow server](https://github.com/Hemantkumaar/chatflow-server).

1. Set `SERVER_URL` in `LoadTestClient.java` to your server, e.g. `ws://localhost:8080/chat/`.
2. Build and run:

```bash
mvn clean package
mvn exec:java -Dexec.mainClass=com.chatflow.client.LoadTestClient
```

## Built with

Java 11, [Java-WebSocket](https://github.com/TooTallNate/Java-WebSocket), Gson, `java.util.concurrent` (`BlockingQueue`, `CountDownLatch`, `Semaphore`, `AtomicInteger`).
