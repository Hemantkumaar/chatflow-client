package com.chatflow.client;

import com.google.gson.Gson;
import org.java_websocket.client.WebSocketClient;
import org.java_websocket.handshake.ServerHandshake;

import java.net.URI;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;

public class WebSocketClientWorker extends WebSocketClient {
    private final BlockingQueue<ChatMessage> messageQueue;
    private final int messagesToSend;
    private final AtomicInteger successCount;
    private final AtomicInteger failCount;
    private final CountDownLatch latch;
    private final Gson gson;
    private final BlockingQueue<MetricData> metricsQueue;
    private final boolean collectMetrics;
    private final CountDownLatch connectionLatch;

    private int messagesSent = 0;
    private int responsesReceived = 0;
    private long sendTime;
    private ChatMessage currentMessage;
    private final Semaphore responseSemaphore = new Semaphore(0);

    public WebSocketClientWorker(URI serverUri, BlockingQueue<ChatMessage> messageQueue,
                                 int messagesToSend, AtomicInteger successCount,
                                 AtomicInteger failCount, CountDownLatch latch,
                                 BlockingQueue<MetricData> metricsQueue,
                                 boolean collectMetrics,
                                 CountDownLatch connectionLatch) {
        super(serverUri);
        this.messageQueue = messageQueue;
        this.messagesToSend = messagesToSend;
        this.successCount = successCount;
        this.failCount = failCount;
        this.latch = latch;
        this.gson = new Gson();
        this.metricsQueue = metricsQueue;
        this.collectMetrics = collectMetrics;
        this.connectionLatch = connectionLatch;
    }

    @Override
    public void onOpen(ServerHandshake handshakedata) {
        connectionLatch.countDown();

        new Thread(() -> {
            try {
                for (int i = 0; i < messagesToSend; i++) {
                    if (!isOpen()) break;

                    currentMessage = messageQueue.poll(10, TimeUnit.SECONDS);
                    if (currentMessage == null) break;

                    String jsonMessage = gson.toJson(currentMessage);
                    sendTime = System.currentTimeMillis();
                    send(jsonMessage);
                    messagesSent++;

                    boolean gotResponse = responseSemaphore.tryAcquire(5, TimeUnit.SECONDS);
                    if (!gotResponse) {
                        failCount.incrementAndGet();
                    }
                }
                close();
            } catch (Exception e) {
                // Silent
            }
        }).start();
    }

    @Override
    public void onMessage(String message) {
        long receiveTime = System.currentTimeMillis();
        long latency = receiveTime - sendTime;
        responsesReceived++;

        try {
            if (message.contains("\"status\":\"success\"")) {
                successCount.incrementAndGet();

                if (collectMetrics && currentMessage != null) {
                    MetricData metric = new MetricData(
                            receiveTime,
                            currentMessage.getMessageType(),
                            latency,
                            200,
                            Integer.parseInt(currentMessage.getRoomId())
                    );
                    metricsQueue.offer(metric);
                }
            } else {
                failCount.incrementAndGet();
            }
        } catch (Exception e) {
            failCount.incrementAndGet();
        }

        responseSemaphore.release();
    }

    @Override
    public void onClose(int code, String reason, boolean remote) {
        latch.countDown();
    }

    @Override
    public void onError(Exception ex) {
        // Silent
    }

    public static class MetricData {
        public long timestamp;
        public String messageType;
        public long latency;
        public int statusCode;
        public int roomId;

        public MetricData(long timestamp, String messageType, long latency,
                          int statusCode, int roomId) {
            this.timestamp = timestamp;
            this.messageType = messageType;
            this.latency = latency;
            this.statusCode = statusCode;
            this.roomId = roomId;
        }
    }
}