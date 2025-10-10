package com.chatflow.client;

import java.time.Instant;
import java.util.Random;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.LinkedBlockingQueue;

public class MessageGenerator implements Runnable {
    private final BlockingQueue<ChatMessage> messageQueue;
    private final int totalMessages;
    private final String[] predefinedMessages;
    private final Random random;

    public MessageGenerator(int totalMessages) {
        this.messageQueue = new LinkedBlockingQueue<>(10000);
        this.totalMessages = totalMessages;
        this.random = new Random();

        this.predefinedMessages = new String[]{
                "Hello everyone!", "How are you doing?", "Great to be here!",
                "What's up?", "Anyone online?", "Good morning!", "Good evening!",
                "How's your day?", "This is awesome!", "Love this chat!",
                "Working on a project", "Need some help here", "Thanks everyone!",
                "See you later!", "Goodbye!", "Have a great day!",
                "Nice to meet you", "Welcome to the chat", "Let's discuss",
                "Any updates?", "Check this out", "That's interesting",
                "I agree with that", "Makes sense", "Good point",
                "Let me think about it", "Sounds good", "Perfect!",
                "Absolutely", "For sure", "Definitely", "Maybe later",
                "Not sure about that", "Could be better", "Well done!",
                "Congratulations!", "Keep it up!", "Great work!",
                "Need more info", "Can you explain?", "Got it, thanks!",
                "No problem", "You're welcome", "Happy to help",
                "Let's do this", "Count me in", "I'm ready",
                "Starting now", "Almost done", "All finished!"
        };
    }

    public BlockingQueue<ChatMessage> getMessageQueue() {
        return messageQueue;
    }

    @Override
    public void run() {
        try {
            for (int i = 0; i < totalMessages; i++) {
                ChatMessage message = generateMessage();
                messageQueue.put(message);

                if ((i + 1) % 50000 == 0) {
                    System.out.println("Generated " + (i + 1) + " messages");
                }
            }
            System.out.println("Message generation complete: " + totalMessages + " messages");
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    private ChatMessage generateMessage() {
        int userId = random.nextInt(100000) + 1;
        String username = "user" + userId;
        String message = predefinedMessages[random.nextInt(predefinedMessages.length)];
        String timestamp = Instant.now().toString();
        String messageType = getRandomMessageType();
        String roomId = String.valueOf(random.nextInt(20) + 1);

        return new ChatMessage(
                String.valueOf(userId),
                username,
                message,
                timestamp,
                messageType,
                roomId
        );
    }

    private String getRandomMessageType() {
        int rand = random.nextInt(100);
        if (rand < 90) return "TEXT";
        else if (rand < 95) return "JOIN";
        else return "LEAVE";
    }
}