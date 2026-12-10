# Project 1: Real-time CLI Chat App with Kafka (Java)

Several terminal windows each act as a chat user. When one user types a message, it appears in everyone's terminal.
The terminals never talk to each other directly. **Every message goes through Kafka.**

```
 Rohit types "hi"
       │
       ▼
 ┌────────────┐   send()   ┌──────────────── KAFKA BROKER ────────────────┐
 │  PRODUCER  │ ─────────► │  Topic: "chat-room"   Partition 0:           │
 └────────────┘            │  ┌─────┬─────┬─────┬─────┐                   │
                           │  │ msg │ msg │ msg │"hi" │ ◄── appended      │
                           │  └─────┴─────┴─────┴─────┘                   │
                           │  offset: 0     1     2     3                 │
                           └──────────────────────────────────────────────┘
                                         │ poll()        │ poll()
                                         ▼               ▼
                                  CONSUMER (Rohit)  CONSUMER (Aman)
```

## Concepts at a glance

| Concept | Meaning | In this app |
|---|---|---|
| Broker | The Kafka server that stores messages | 1 Kafka server in Docker |
| Topic | A named category of messages | `chat-room` |
| Partition | An ordered log inside a topic | 1 partition, so messages stay in order |
| Offset | A message's position number in a partition | 0, 1, 2, … |
| Producer | Sends messages | Reads your typing |
| Consumer | Reads messages | Prints the chat |
| Consumer group | Consumers that share work. **Within one group, each message goes to only ONE consumer** | Each user gets their **own** group, so everyone sees every message |
| Serialization | Object → bytes | ChatMessage → JSON → bytes |

Kafka **keeps messages after they're read** (7 days by default). Each consumer group only remembers *which offset it has reached*.
`auto.offset.reset` decides where a **new** group starts: `latest` (only new messages) or `earliest` (the full history).

A message (record) = key + value + timestamp:
```
key:   "rohit"
value: {"user":"rohit","text":"hi everyone!","timestamp":1764400860000}
```

---

## Step 0: Install Maven
```bash
brew install maven
mvn -version
```

## Step 1: Create the folders ✅
```bash
mkdir -p ~/kafka-projects/project1-chat/src/main/java/com/rohit/chat
mkdir -p ~/kafka-projects/project1-chat/src/main/resources
cd ~/kafka-projects/project1-chat
```

The finished project:
```
project1-chat/
├── docker-compose.yml
├── pom.xml
└── src/main/
    ├── resources/simplelogger.properties
    └── java/com/rohit/chat/
        ├── Hello.java
        ├── ChatMessage.java
        ├── ChatProducer.java
        ├── ChatConsumer.java
        └── ChatApp.java
```
In Java, folders = **packages**. A file in `com/rohit/chat/` must start with `package com.rohit.chat;`.

---

## Step 2: Start Kafka with Docker

`docker-compose.yml`:
```yaml
services:
  kafka:
    image: apache/kafka:4.1.0          # official Kafka image
    container_name: kafka              # so we can refer to it by name
    ports:
      - "9092:9092"                    # your Mac's port 9092 → container's port 9092
    environment:
      KAFKA_NODE_ID: 1                                 # this server's ID
      KAFKA_PROCESS_ROLES: broker,controller           # KRaft mode: one server does both jobs (no ZooKeeper)
      KAFKA_LISTENERS: PLAINTEXT://:9092,CONTROLLER://:9093   # ports Kafka listens on
      KAFKA_ADVERTISED_LISTENERS: PLAINTEXT://localhost:9092  # address clients should connect to
      KAFKA_CONTROLLER_LISTENER_NAMES: CONTROLLER
      KAFKA_LISTENER_SECURITY_PROTOCOL_MAP: CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT
      KAFKA_CONTROLLER_QUORUM_VOTERS: 1@localhost:9093
      KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR: 1        # only 1 broker, so 1 copy of internal topics
      KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR: 1
      KAFKA_TRANSACTION_STATE_LOG_MIN_ISR: 1
      KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS: 0        # consumers join groups instantly
      KAFKA_NUM_PARTITIONS: 1                          # default partitions for new topics
```

```bash
docker compose up -d        # -d = run in background
docker ps                   # you should see a container named "kafka"
docker logs kafka | tail    # look for "Kafka Server started"
```
**Broker** = stores and serves messages. **Controller** = manages the cluster's metadata. KRaft builds the controller into Kafka, so ZooKeeper isn't needed.

---

## Step 3: Try Kafka with no code (CLI tools)

```bash
# 3a. create a test topic
docker exec -it kafka /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server localhost:9092 \
  --create --topic test-topic --partitions 1 --replication-factor 1

# 3b. list / describe topics
docker exec -it kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --list
docker exec -it kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --describe --topic test-topic

# 3c. Terminal A: producer (type lines, press Enter)
docker exec -it kafka /opt/kafka/bin/kafka-console-producer.sh \
  --bootstrap-server localhost:9092 --topic test-topic

# 3d. Terminal B: consumer
docker exec -it kafka /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 --topic test-topic --from-beginning
```
Press `Ctrl+C` to stop each one. Then create the real topic:
```bash
docker exec -it kafka /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server localhost:9092 \
  --create --topic chat-room --partitions 1 --replication-factor 1
```

---

## Step 4: Maven setup

Maven downloads libraries and builds the project (like pip or npm). You list what you need in `pom.xml`.

`pom.xml`:
```xml
<?xml version="1.0" encoding="UTF-8"?>
<project xmlns="http://maven.apache.org/POM/4.0.0"
         xmlns:xsi="http://www.w3.org/2001/XMLSchema-instance"
         xsi:schemaLocation="http://maven.apache.org/POM/4.0.0 https://maven.apache.org/xsd/maven-4.0.0.xsd">
  <modelVersion>4.0.0</modelVersion>

  <!-- Your project's identity -->
  <groupId>com.rohit</groupId>
  <artifactId>project1-chat</artifactId>
  <version>1.0</version>

  <properties>
    <maven.compiler.release>21</maven.compiler.release>   <!-- Java language level -->
    <project.build.sourceEncoding>UTF-8</project.build.sourceEncoding>
  </properties>

  <!-- Libraries Maven will download for us -->
  <dependencies>
    <!-- The official Kafka Java client: KafkaProducer, KafkaConsumer -->
    <dependency>
      <groupId>org.apache.kafka</groupId>
      <artifactId>kafka-clients</artifactId>
      <version>4.1.0</version>
    </dependency>

    <!-- Jackson: converts Java objects <-> JSON -->
    <dependency>
      <groupId>com.fasterxml.jackson.core</groupId>
      <artifactId>jackson-databind</artifactId>
      <version>2.18.2</version>
    </dependency>

    <!-- Logging (Kafka client needs it) -->
    <dependency>
      <groupId>org.slf4j</groupId>
      <artifactId>slf4j-api</artifactId>
      <version>2.0.16</version>
    </dependency>
    <dependency>
      <groupId>org.slf4j</groupId>
      <artifactId>slf4j-simple</artifactId>
      <version>2.0.16</version>
    </dependency>
  </dependencies>

  <build>
    <plugins>
      <!-- Compiles .java into .class files -->
      <plugin>
        <groupId>org.apache.maven.plugins</groupId>
        <artifactId>maven-compiler-plugin</artifactId>
        <version>3.13.0</version>
      </plugin>
      <!-- Lets us run a class with: mvn exec:java -->
      <plugin>
        <groupId>org.codehaus.mojo</groupId>
        <artifactId>exec-maven-plugin</artifactId>
        <version>3.5.0</version>
        <configuration>
          <cleanupDaemonThreads>false</cleanupDaemonThreads>
        </configuration>
      </plugin>
    </plugins>
  </build>
</project>
```

`src/main/resources/simplelogger.properties` (hides Kafka's chatty INFO logs):
```properties
org.slf4j.simpleLogger.defaultLogLevel=warn
```

---

## Step 5: Java warm-up, `Hello.java`

`src/main/java/com/rohit/chat/Hello.java`:
```java
package com.rohit.chat;              // must match the folder path

import java.util.Scanner;            // "import" = use a class from Java's library

public class Hello {                 // a class = a container for code; name must match the file name

    // main() is where the program starts. Always written exactly like this.
    public static void main(String[] args) {
        Scanner scanner = new Scanner(System.in);   // reads keyboard input
                                                    // "new" creates an object

        System.out.print("What's your name? ");     // print without a new line
        String name = scanner.nextLine();           // waits until you press Enter

        int count = 3;                              // int = whole number, String = text
        while (count > 0) {                         // loop while the condition is true
            System.out.println("Hello, " + name + "! (" + count + ")");  // + joins text
            count--;                                // count = count - 1
        }
    }
}
```
```bash
mvn -q compile exec:java -Dexec.mainClass=com.rohit.chat.Hello
```
`compile` turns your code into bytecode. `exec:java` runs the class. `-q` = quiet. The first run is slow because Maven downloads the libraries.

---

## Step 6: The message object, `ChatMessage.java`

```java
package com.rohit.chat;

import com.fasterxml.jackson.databind.ObjectMapper;

/**
 * A "record" is a short way to make a class that just holds data.
 * This one line automatically gives us:
 *   - a constructor:  new ChatMessage("rohit", "hi", 12345)
 *   - getters:        msg.user(), msg.text(), msg.timestamp()
 *   - toString(), equals(), hashCode()
 */
public record ChatMessage(String user, String text, long timestamp) {

    // One shared JSON converter. "static" = belongs to the class, not to each object.
    private static final ObjectMapper MAPPER = new ObjectMapper();

    // Object -> JSON text   e.g. {"user":"rohit","text":"hi","timestamp":1764400860000}
    public String toJson() {
        try {
            return MAPPER.writeValueAsString(this);
        } catch (Exception e) {                       // try/catch = handle errors
            throw new RuntimeException("Could not convert to JSON", e);
        }
    }

    // JSON text -> Object
    public static ChatMessage fromJson(String json) {
        try {
            return MAPPER.readValue(json, ChatMessage.class);
        } catch (Exception e) {
            throw new RuntimeException("Not valid chat JSON: " + json, e);
        }
    }
}
```
Kafka stores only **bytes**: object → JSON string (Jackson) → bytes (`StringSerializer`). The consumer does the reverse.

---

## Step 7: The producer, `ChatProducer.java`

```java
package com.rohit.chat;

import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringSerializer;

import java.util.Properties;
import java.util.Scanner;

public class ChatProducer {

    public static void main(String[] args) {
        // 1) Configuration: Properties is a key -> value settings map
        Properties props = new Properties();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092");   // where Kafka is
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());   // key -> bytes
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName()); // value -> bytes
        props.put(ProducerConfig.ACKS_CONFIG, "all");   // wait until Kafka has safely stored the message

        Scanner scanner = new Scanner(System.in);
        System.out.print("Enter your name: ");
        String name = scanner.nextLine().trim();       // trim() removes extra spaces

        // 2) Create the producer.
        // <String, String> means: key type is String, value type is String.
        // try ( ... ) = "try-with-resources": closes the producer automatically at the end
        try (KafkaProducer<String, String> producer = new KafkaProducer<>(props)) {
            System.out.println("Type messages. Type 'exit' to quit.");

            while (scanner.hasNextLine()) {
                String text = scanner.nextLine().trim();
                if (text.equalsIgnoreCase("exit")) break;   // break = leave the loop
                if (text.isEmpty()) continue;               // continue = skip to the next loop round

                ChatMessage msg = new ChatMessage(name, text, System.currentTimeMillis());

                // 3) A record = (topic, key, value)
                ProducerRecord<String, String> record =
                        new ProducerRecord<>("chat-room", name, msg.toJson());

                // 4) Send. This is ASYNC: it returns immediately, and the "callback"
                //    (metadata, exception) -> {...} runs later when Kafka replies.
                //    That arrow syntax is a "lambda" = a small function written inline.
                producer.send(record, (metadata, exception) -> {
                    if (exception != null) {
                        System.err.println("Failed: " + exception.getMessage());
                    } else {
                        System.out.printf("  ✓ stored in partition %d at offset %d%n",
                                metadata.partition(), metadata.offset());
                    }
                });
            }
        }   // <- producer.close() runs here: sends any pending messages, then shuts down
        System.out.println("Bye!");
    }
}
```
- `send()` puts messages in a buffer, and a background thread sends them in batches.
- The **key** decides the partition (this matters in Project 2).

Test it:
```bash
# Terminal B (watch raw messages)
docker exec -it kafka /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 --topic chat-room --property print.key=true

# Terminal A (your Java producer)
mvn -q compile exec:java -Dexec.mainClass=com.rohit.chat.ChatProducer
```

---

## Step 8: The consumer, `ChatConsumer.java`

```java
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

    private static final DateTimeFormatter TIME =
            DateTimeFormatter.ofPattern("HH:mm:ss").withZone(ZoneId.systemDefault());

    public static void main(String[] args) {
        // Read optional command-line arguments. "x ? a : b" means: if x then a else b
        String groupId     = args.length > 0 ? args[0] : "chat-viewer";
        String offsetReset = args.length > 1 ? args[1] : "latest";

        Properties props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092");
        props.put(ConsumerConfig.GROUP_ID_CONFIG, groupId);                    // which consumer group
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());   // bytes -> key
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName()); // bytes -> value
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, offsetReset);       // where to start if the group is NEW

        try (KafkaConsumer<String, String> consumer = new KafkaConsumer<>(props)) {
            consumer.subscribe(List.of("chat-room"));     // List.of(...) makes a list
            System.out.println("Listening as group '" + groupId + "' (start: " + offsetReset + ")");

            // The POLL LOOP: the heart of every Kafka consumer
            while (true) {
                // Ask Kafka: "any new messages?" Wait up to 500 ms for an answer.
                ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(500));

                for (ConsumerRecord<String, String> record : records) {   // "for each record in records"
                    printRecord(record);
                }
            }
        }
    }

    static void printRecord(ConsumerRecord<String, String> record) {
        try {
            ChatMessage msg = ChatMessage.fromJson(record.value());
            String time = TIME.format(Instant.ofEpochMilli(msg.timestamp()));
            System.out.printf("[%s] %s: %s   (offset %d)%n", time, msg.user(), msg.text(), record.offset());
        } catch (RuntimeException e) {
            // A message that isn't our JSON (for example, typed from the CLI). Don't crash, just show it.
            System.out.printf("[raw] %s   (offset %d)%n", record.value(), record.offset());
        }
    }
}
```
- **`poll()`**: consumers *pull* messages. Kafka never pushes them.
- **Auto-commit** (every 5 seconds by default) saves "group X has read up to offset N" in Kafka.
- **`auto.offset.reset`** applies **only when the group has no saved offset yet**.

Test it:
```bash
mvn -q compile exec:java -Dexec.mainClass=com.rohit.chat.ChatConsumer -Dexec.args="viewer-1 earliest"
mvn -q compile exec:java -Dexec.mainClass=com.rohit.chat.ChatProducer
```

---

## Step 9: The final chat app, `ChatApp.java`

Two threads run at the same time. The **main thread** reads your keyboard and sends with the producer. The **receiver thread** runs the poll loop and prints messages.

```java
package com.rohit.chat;

import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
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
        Scanner scanner = new Scanner(System.in);
        System.out.print("Enter your name: ");
        String name = scanner.nextLine().trim();

        // Optional args: [offsetReset] [groupId]
        String offsetReset = args.length > 0 ? args[0] : "latest";
        String groupId     = args.length > 1 ? args[1] : "chat-" + name;   // each user = own group

        KafkaConsumer<String, String> consumer = new KafkaConsumer<>(consumerProps(groupId, offsetReset));

        // Start the receiver on a separate thread. () -> ... is a lambda (the code the thread runs).
        Thread receiver = new Thread(() -> receiveLoop(consumer, name));
        receiver.start();

        try (KafkaProducer<String, String> producer = new KafkaProducer<>(producerProps())) {
            System.out.println("Welcome " + name + "! (group: " + groupId + ") Type messages, 'exit' to quit.");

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

        // Clean shutdown: wakeup() is the ONLY consumer method that's safe to call from another thread.
        // It makes poll() throw WakeupException, so the receiver loop can end.
        consumer.wakeup();
        receiver.join();          // wait for the receiver thread to finish
        System.out.println("Left the chat. Bye!");
    }

    private static void receiveLoop(KafkaConsumer<String, String> consumer, String myName) {
        try {
            consumer.subscribe(List.of(TOPIC));
            while (true) {
                for (ConsumerRecord<String, String> record : consumer.poll(Duration.ofMillis(500))) {
                    try {
                        ChatMessage msg = ChatMessage.fromJson(record.value());
                        String who = msg.user().equals(myName) ? "you" : msg.user();
                        String time = TIME.format(Instant.ofEpochMilli(msg.timestamp()));
                        System.out.printf("[%s] %s: %s%n", time, who, msg.text());
                    } catch (RuntimeException e) {
                        System.out.println("[raw] " + record.value());
                    }
                }
            }
        } catch (WakeupException e) {
            // Expected when we call wakeup() during shutdown. Nothing to do.
        } finally {
            consumer.close();     // commits final offsets and leaves the group cleanly
        }
    }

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
```
Run it in 2–3 terminals, using a different name in each:
```bash
mvn -q compile exec:java -Dexec.mainClass=com.rohit.chat.ChatApp
```
Your own messages show as `you: ...`, which proves the full trip **you → Kafka → back to you**. Type `exit` to leave cleanly.

---

## Step 10: Experiments

1. **Everyone sees everything:** run 3 users (rohit, aman, priya). Each one is in their own group, so every group gets every message.
2. **Missed messages arrive later:** rohit types `exit`, aman sends 3 messages, then rohit rejoins and receives all 3. The group `chat-rohit` saved its offset.
3. **Replay history:** join as a brand-new name with
   `mvn -q compile exec:java -Dexec.mainClass=com.rohit.chat.ChatApp -Dexec.args="earliest"`
   and the full history appears. Exit and rejoin with the same name and `earliest`: **no** replay this time, because the group already has a saved offset.
4. **Same group (a surprise):** run two apps with `-Dexec.args="latest team"`. Only **one** of them receives messages, because 1 partition can be read by only 1 consumer per group. Exit the active one and the other takes over (**rebalance**). You'll see real splitting in Project 2 with 3 partitions.
5. **Offsets and lag:**
   ```bash
   docker exec -it kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 --list
   docker exec -it kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 --describe --group chat-rohit
   ```
   `CURRENT-OFFSET` = how far the group has read. `LOG-END-OFFSET` = the latest offset in the topic. `LAG` = unread messages. Exit rohit, send messages from aman, and watch the lag grow.
6. **Kafka goes down:** run `docker stop kafka` while chatting, then `docker start kafka`. The clients reconnect on their own.
   (There's no volume, so `docker compose down` deletes all data. `stop`/`start` keeps it.)

---

## Common problems

| Problem | Fix |
|---|---|
| `Connection to node -1 could not be established` | Kafka isn't running → `docker compose up -d` |
| `package org.apache.kafka... does not exist` | Check `pom.xml` and run commands from `project1-chat/` |
| `class X is public, should be declared in a file named...` | The file name must exactly match the class name |
| Too many log lines | `simplelogger.properties` must be in `src/main/resources/` |
| Typing and incoming messages overlap | Normal for a simple terminal chat. It's only cosmetic |
