package com.rohit.chat;

import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.serialization.StringDeserializer;

import java.time.Duration;
import java.time.Instant;
import java.time.ZoneId;
import java.time.format.DateTimeFormatter;
import java.util.List;
import java.util.Properties;

public class ChatConsumer {

    private static final String TOPIC = "chat-room";

    // Turns a timestamp into a readable time like 14:30:05
    private static final DateTimeFormatter TIME =
            DateTimeFormatter.ofPattern("HH:mm:ss").withZone(ZoneId.systemDefault());

    public static void main(String[] args) {

        // ---------- 1) Read the command-line arguments ----------
        String groupId     = args.length > 0 ? args[0] : "chat-viewer";
        String offsetReset = args.length > 1 ? args[1] : "latest";

        // ---------- 2) Consumer configuration ----------
        Properties props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092");
        props.put(ConsumerConfig.GROUP_ID_CONFIG, groupId);
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, offsetReset);

        // ---------- 3) Create the consumer and subscribe ----------
        try (KafkaConsumer<String, String> consumer = new KafkaConsumer<>(props)) {
            consumer.subscribe(List.of(TOPIC));
            System.out.println("Listening as group '" + groupId + "'. Press Ctrl+C to stop.");

            // ---------- 4) The poll loop ----------
            while (true) {
                ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(500));

                for (ConsumerRecord<String, String> record : records) {
                    printRecord(record);
                }
            }
        }
    }

    // ---------- 5) Print one message ----------
    static void printRecord(ConsumerRecord<String, String> record) {
        try {
            ChatMessage msg = ChatMessage.fromJson(record.value());
            String time = TIME.format(Instant.ofEpochMilli(msg.timestamp()));
            System.out.printf("[%s] %s: %s   (offset %d)%n",
                    time, msg.user(), msg.text(), record.offset());
        } catch (RuntimeException e) {
            System.out.printf("[raw] %s   (offset %d)%n", record.value(), record.offset());
        }
    }
}