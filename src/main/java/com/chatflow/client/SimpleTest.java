package com.chatflow.client;

import com.google.gson.Gson;
import org.java_websocket.client.WebSocketClient;
import org.java_websocket.handshake.ServerHandshake;

import java.net.URI;

public class SimpleTest {
    public static void main(String[] args) throws Exception {
        System.out.println("Testing single message...");

        WebSocketClient client = new WebSocketClient(new URI("ws://localhost:8080/chat/1")) {
            @Override
            public void onOpen(ServerHandshake handshake) {
                System.out.println("✓ Connected!");

                ChatMessage msg = new ChatMessage(
                        "12345",
                        "testuser",
                        "Hello World",
                        java.time.Instant.now().toString(),
                        "TEXT",
                        "1"
                );

                String json = new Gson().toJson(msg);
                System.out.println("Sending: " + json);
                send(json);
            }

            @Override
            public void onMessage(String message) {
                System.out.println("✓ Received response: " + message);
                System.out.println("Contains 'success': " + message.contains("\"status\":\"success\""));
                close();
            }

            @Override
            public void onClose(int code, String reason, boolean remote) {
                System.out.println("Connection closed");
                System.exit(0);
            }

            @Override
            public void onError(Exception ex) {
                System.err.println("Error: " + ex.getMessage());
            }
        };

        client.connect();
        Thread.sleep(5000);
    }
}