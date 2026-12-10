package com.rohit.chat;

import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringSerializer;

import java.util.Properties;
import java.util.Scanner;

public class ChatProducer {

    private static final String TOPIC = "chat-room";

    public static void main(String[] args) {

        // ---------- 1) Producer configuration ----------
        Properties props = new Properties();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092");
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.ACKS_CONFIG, "all");

        // ---------- 2) Ask the user's name ----------
        Scanner scanner = new Scanner(System.in);
        System.out.print("Enter your name: ");
        String name = scanner.nextLine().trim();

        // ---------- 3) Create the producer ----------
        try (KafkaProducer<String, String> producer = new KafkaProducer<>(props)) {

            System.out.println("Connected! Type messages. Type 'exit' to quit.");

            // ---------- 4) Read lines and send each one ----------
            while (scanner.hasNextLine()) {
                String text = scanner.nextLine().trim();

                if (text.equalsIgnoreCase("exit")) {
                    break;
                }
                if (text.isEmpty()) {
                    continue;
                }

                // Build the message object and turn it into JSON
                ChatMessage msg = new ChatMessage(name, text, System.currentTimeMillis());
                String json = msg.toJson();

                // A record = (topic, key, value)
                ProducerRecord<String, String> record = new ProducerRecord<>(TOPIC, name, json);

                // Send it (async) with a callback that runs when Kafka replies
                producer.send(record, (metadata, exception) -> {
                    if (exception != null) {
                        System.err.println("  ✗ Failed to send: " + exception.getMessage());
                    } else {
                        System.out.printf("  ✓ stored in partition %d at offset %d%n",
                                metadata.partition(), metadata.offset());
                    }
                });
            }

        } // <- producer.close() runs automatically here

        System.out.println("Producer closed. Bye!");
    }
}