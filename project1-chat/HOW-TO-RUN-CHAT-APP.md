# Kafka Chat App: How to Run and How It Works

A group chat in the terminal, built with Java and Kafka.

## Quick start

**1. Open Docker Desktop**, then go to the project folder:

```bash
cd ~/kafka-projects/project1-chat
```

**2. Start Kafka:**

```bash
docker compose up -d
```

**3. Start the chat.** Run this in 2 or 3 terminals, with a **different name** in each:

```bash
mvn -q compile exec:java -Dexec.mainClass=com.rohit.chat.ChatApp
```

**4. Chat!** Wait about 5 seconds, then type a message and press Enter.

**5. Leave the chat:** type `exit`. Avoid `Ctrl + C`, because Kafka then takes about 45 seconds to notice you left.

**6. Stop Kafka** (keeps your messages):

```bash
docker stop kafka
```

> Names are case-sensitive: `Rohit` and `rohit` are two different users.
>
> Don't use `docker compose down` unless you want to delete all messages.

---

## What is this project?

It's like a tiny WhatsApp group. The users never connect to each other: **every message goes through Kafka**.

Think of Kafka as a **notice board**:

- Rohit pins a note on the board.
- Mohit and Monika read it whenever they like.
- The note stays there after they read it, and Kafka removes it after about 7 days.

## Diagram

```
                       Rohit types "Hi all"
                                │
                                ▼
                   ┌─────────────────────────┐
                   │         ChatApp         │
                   │  Java → JSON → bytes    │
                   └────────────┬────────────┘
                                │ PRODUCER sends
                                ▼
 ╔═════════════════════ KAFKA (in Docker) ═════════════════════╗
 ║                                                             ║
 ║   Topic: chat-room          Partition 0                     ║
 ║   ┌─────────┬─────────┬─────────┬──────────┐                ║
 ║   │  hello  │  kafka  │   bye   │  Hi all  │  ◄── new       ║
 ║   └─────────┴─────────┴─────────┴──────────┘                ║
 ║   offset 0       1         2         3                      ║
 ║                                                             ║
 ╚══════════╤═══════════════════╤═══════════════════╤══════════╝
            │                   │                   │ CONSUMERS read
            ▼                   ▼                   ▼
     ┌─────────────┐     ┌─────────────┐     ┌─────────────┐
     │    Rohit    │     │    Mohit    │     │   Monika    │
     │ you: Hi all │     │Rohit: Hi all│     │Rohit: Hi all│
     └─────────────┘     └─────────────┘     └─────────────┘
 group: chat-Rohit    group: chat-Mohit   group: chat-Monika
```

## Example: one message's journey

1. **Rohit types** `Hi all`.
2. **The app turns it into JSON:** `{"user":"Rohit","text":"Hi all","timestamp":...}`
3. **The producer turns the JSON into bytes** and sends them to Kafka.
4. **Kafka saves it** in `chat-room` at offset 3.
5. **Each user's consumer reads it** and turns it back into a chat message.
6. **Mohit and Monika see** `Rohit: Hi all`, and Rohit sees `you: Hi all`.

If Monika is offline, Kafka remembers where Monika stopped reading and delivers the missed messages later.

---

## Useful commands

**See all saved messages** (press `Ctrl + C` to stop):

```bash
docker exec -it kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic chat-room --from-beginning
```

**List all topics:**

```bash
docker exec -it kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --list
```

**See every group's position and unread messages (lag):**

```bash
docker exec -it kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 --describe --all-groups
```

**Join as a new user and see the old messages:**

```bash
mvn -q compile exec:java -Dexec.mainClass=com.rohit.chat.ChatApp -Dexec.args="earliest"
```

This works only for a name that has never joined before.

---

## How to put two users in the same group

Run this in two terminals, with a different name in each:

```bash
mvn -q compile exec:java -Dexec.mainClass=com.rohit.chat.ChatApp -Dexec.args="latest team"
```

- `latest`: a new group reads only new messages.
- `team`: the group name. Both users must have the same one.

```
Normal chat                       Same group

Rohit → chat-Rohit                Rohit ─┐
Mohit → chat-Mohit                       ├─► team
                                  Mohit ─┘

Both get every message            Only ONE of them gets the messages
```

A Kafka group isn't like a WhatsApp group. Users in the same Kafka group **share** the messages. For a normal chat, leave out `-Dexec.args`.

---

## Kafka words in simple language

| Word | Simple meaning | In this chat |
|---|---|---|
| **Broker** | The Kafka server | Runs in Docker |
| **Topic** | A named place for messages | `chat-room` |
| **Partition** | An ordered list inside a topic | We use one |
| **Offset** | A message's position number | 0, 1, 2, 3... |
| **Producer** | Sends messages | Sends what you type |
| **Consumer** | Reads messages | Shows you the chat |
| **Consumer group** | Readers that share one reading position | One for each user |
| **Lag** | Number of unread messages | Miss 3 messages = lag 3 |
| **Rebalance** | Kafka gives a partition to another reader | When a user leaves a shared group |

## What each file does

| File | What it does |
|---|---|
| `ChatApp.java` | **The main app.** Sends and reads messages together. |
| `ChatMessage.java` | One chat message, and its JSON conversion |
| `ChatProducer.java` | Practice: only sends messages |
| `ChatConsumer.java` | Practice: only reads messages |
| `Hello.java` | Practice: basic Java |
| `JsonDemo.java` | Practice: testing the JSON conversion |
| `docker-compose.yml` | Runs Kafka in Docker |
| `pom.xml` | Lists the libraries Maven downloads |
| `GUIDE.md` | The full step-by-step guide for building the project |

## Common problems

| Problem | Fix |
|---|---|
| `Cannot connect to the Docker daemon` | Open Docker Desktop and wait for it to start |
| `Connection to node -1 could not be established` | Kafka isn't running: `docker compose up -d` |
| `no configuration file provided` or `there is no POM in this directory` | Run `cd ~/kafka-projects/project1-chat` first |
| A user gets no messages | Another user may have the same name or group. Use different names. |
| `Group ... not found` | Check the capital letters in the name |
