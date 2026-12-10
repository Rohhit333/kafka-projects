package com.rohit.chat;

public class JsonDemo {

    public static void main(String[] args) {
        // 1) Create a message using the record's automatic constructor
        long now = System.currentTimeMillis();
        ChatMessage original = new ChatMessage("rohit", "hi everyone!", now);

        // 2) Read the fields using the automatic accessor methods
        System.out.println("user      = " + original.user());
        System.out.println("text      = " + original.text());
        System.out.println("timestamp = " + original.timestamp());

        // 3) The automatic toString()
        System.out.println("toString  = " + original);

        // 4) Object -> JSON (this is what the producer will send to Kafka)
        String json = original.toJson();
        System.out.println("JSON      = " + json);

        // 5) JSON -> Object (this is what the consumer will do)
        ChatMessage copy = ChatMessage.fromJson(json);
        System.out.println("back      = " + copy);

        // 6) The automatic equals(): same data = equal
        System.out.println("same data? " + original.equals(copy));

        // 7) Reading text that is NOT valid JSON
        try {
            ChatMessage.fromJson("hello kafka");
        } catch (RuntimeException e) {
            System.out.println("Error caught: " + e.getMessage());
        }

        System.out.println("Program continues normally after the error.");
    }
}