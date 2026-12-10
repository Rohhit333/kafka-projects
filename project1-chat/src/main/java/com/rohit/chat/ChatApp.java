package com.rohit.chat;

import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.errors.WakeupException;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;

import java.time.Duration;
import java.time.Instant;
import java.time.ZoneId;
import java.time.format.DateTimeFormatter;
import java.util.List;
import java.util.Properties;
import java.util.Scanner;

public class ChatApp {

    private static final String TOPIC = "chat-room";
    private static final String BOOTSTRAP = "localhost:9092";
    private static final DateTimeFormatter TIME =
            DateTimeFormatter.ofPattern("HH:mm:ss").withZone(ZoneId.systemDefault());

    public static void main(String[] args) throws InterruptedException {

        // ---------- 1) Ask for the name and choose the group ----------
        Scanner scanner = new Scanner(System.in);
        System.out.print("Enter your name: ");
        String name = scanner.nextLine().trim();

        String offsetReset = args.length > 0 ? args[0] : "latest";
        String groupId     = args.length > 1 ? args[1] : "chat-" + name;

        // ---------- 2) Start the receiver thread ----------
        KafkaConsumer<String, String> consumer =
                new KafkaConsumer<>(consumerProps(groupId, offsetReset));
        Thread receiver = new Thread(() -> receiveLoop(consumer, name));
        receiver.start();

        // ---------- 3) Main thread: read typing and send ----------
        try (KafkaProducer<String, String> producer = new KafkaProducer<>(producerProps())) {
            System.out.println("Welcome " + name + "! Type messages, or 'exit' to quit.");

            while (scanner.hasNextLine()) {
                String text = scanner.nextLine().trim();
                if (text.equalsIgnoreCase("exit")) break;
                if (text.isEmpty()) continue;

                ChatMessage msg = new ChatMessage(name, text, System.currentTimeMillis());
                producer.send(new ProducerRecord<>(TOPIC, name, msg.toJson()), (metadata, ex) -> {
                    if (ex != null) System.err.println("Send failed: " + ex.getMessage());
                });
            }
        }

        // ---------- 4) Shut down cleanly ----------
        consumer.wakeup();     // tell the receiver to stop
        receiver.join();       // wait until it has stopped
        System.out.println("Left the chat. Bye!");
    }

    // ---------- Runs on the receiver thread ----------
    private static void receiveLoop(KafkaConsumer<String, String> consumer, String myName) {
        try {
            consumer.subscribe(List.of(TOPIC));
            while (true) {
                ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(500));
                for (ConsumerRecord<String, String> record : records) {
                    printRecord(record, myName);
                }
            }
        } catch (WakeupException e) {
            // Expected: wakeup() was called because we are quitting
        } finally {
            consumer.close();
        }
    }

    private static void printRecord(ConsumerRecord<String, String> record, String myName) {
        try {
            ChatMessage msg = ChatMessage.fromJson(record.value());
            String who = myName.equals(msg.user()) ? "you" : msg.user();
            String time = TIME.format(Instant.ofEpochMilli(msg.timestamp()));
            System.out.printf("[%s] %s: %s%n", time, who, msg.text());
        } catch (RuntimeException e) {
            System.out.println("[raw] " + record.value());
        }
    }

    // ---------- Settings ----------
    private static Properties producerProps() {
        Properties p = new Properties();
        p.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, BOOTSTRAP);
        p.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        p.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        p.put(ProducerConfig.ACKS_CONFIG, "all");
        return p;
    }

    private static Properties consumerProps(String groupId, String offsetReset) {
        Properties p = new Properties();
        p.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, BOOTSTRAP);
        p.put(ConsumerConfig.GROUP_ID_CONFIG, groupId);
        p.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        p.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        p.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, offsetReset);
        return p;
    }
}