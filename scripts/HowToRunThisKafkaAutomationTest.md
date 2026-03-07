# How This Kafka Automation Project Runs

This document explains how the project works: how it connects to Kafka, how messages are **produced** to a topic, and how they are **consumed** in the test.

---

## 1. High-Level Flow

```
┌─────────────────┐         ┌──────────────────┐         ┌─────────────────┐
│  Test class     │  send()  │  Kafka Broker    │  poll() │  Test class     │
│  (Producer)     │ ───────► │  localhost:9092  │ ◄────── │  (Consumer)     │
│                 │          │                  │         │                 │
│  KafkaProducer  │          │  Topic:          │         │  KafkaConsumer  │
│  Helper         │          │  automation-     │         │  Helper         │
│                 │          │  test-topic      │         │                 │
└─────────────────┘          └──────────────────┘         └─────────────────┘
```

1. The test creates a **producer** and a **consumer**, both pointing at the same broker (`localhost:9092`).
2. The consumer **subscribes** to the topic `automation-test-topic`.
3. The producer **sends** a message (key + value) to that topic.
4. The consumer **polls** the broker and receives the message.
5. The test **asserts** that the received key and value match what was sent.

---

## 2. Configuration: Connecting to the Broker

**`KafkaConfig`** (`src/main/java/com/kafka/automation/config/KafkaConfig.java`)

- **`DEFAULT_BOOTSTRAP_SERVERS = "localhost:9092"`**  
  This is the address of the Kafka broker. All clients use it to discover the cluster and talk to brokers.

- **`producerConfig(bootstrapServers)`**  
  Builds a map of producer settings:
  - `bootstrap.servers` → broker address
  - `key.serializer` / `value.serializer` → turn Java `String` key and value into bytes for the wire (we use `StringSerializer`)

- **`consumerConfig(bootstrapServers, groupId)`**  
  Builds a map of consumer settings:
  - `bootstrap.servers` → same broker address
  - `key.deserializer` / `value.deserializer` → turn bytes back into `String`
  - `group.id` → consumer group (e.g. `automation-test-group`); Kafka uses it for offset tracking and load balancing
  - `auto.offset.reset = "earliest"` → if the group has no offset yet, start from the beginning of the topic
  - `enable.auto.commit = true` → consumer commits offsets automatically after processing

So: **topics and messages** are not “created” by config; the config only defines **how** the producer and consumer connect to the broker and (de)serialize data. The **topic** is used by name when producing and subscribing; Kafka creates it automatically if `auto.create.topics.enable` is true on the broker.

---

## 3. Producing Messages (Topic + Key + Value)

**`KafkaProducerHelper`** (`src/main/java/com/kafka/automation/KafkaProducerHelper.java`)

- **Constructor**  
  Creates a `KafkaProducer<String, String>` using `KafkaConfig.producerConfig(...)`. So the producer is configured with the same broker and serializers as above.

- **`send(topic, key, value)`**  
  1. Builds a **`ProducerRecord<String, String>`** with:
     - **topic** → e.g. `"automation-test-topic"` (the logical channel; partitions live under this topic on the broker)
     - **key** → optional; can be `null`; we use `"test-key"` in the test
     - **value** → the message body, e.g. `"Hello Kafka Automation"`
  2. Calls **`producer.send(record, callback)`**  
     The Kafka client sends this record to the broker. The broker appends it to one of the topic’s partitions (chosen by key or round‑robin if key is null). The callback is used for logging success/failure.
  3. Returns a **`Future<RecordMetadata>`** so the test can wait for the send to complete (e.g. `sendFuture.get()`).

So: **producing** = creating a `ProducerRecord` for a **topic** with **key** and **value**, then **sending** it through the producer to the broker. The broker stores it in the topic’s log (partition).

---

## 4. Consuming Messages (Subscribe + Poll)

**`KafkaConsumerHelper`** (`src/main/java/com/kafka/automation/KafkaConsumerHelper.java`)

- **Constructor**  
  Creates a `KafkaConsumer<String, String>` using `KafkaConfig.consumerConfig(bootstrapServers, groupId)`. So the consumer uses the same broker and the same (de)serializers and group settings as in config.

- **`subscribe(topic)`**  
  Calls **`consumer.subscribe(Collections.singletonList(topic))`**.  
  This tells the consumer: “I want to read from this **topic**.” The broker (and the consumer group coordinator) assign partitions of that topic to this consumer. No messages are read yet; this only sets the subscription.

- **`poll(timeout)`**  
  1. Calls **`consumer.poll(Duration)`** (e.g. 5 seconds).  
     The consumer fetches any available records from the assigned partitions. It blocks up to the given duration if no data is available.
  2. Returns **`ConsumerRecords<String, String>`**, which we convert to a **`List<ConsumerRecord<String, String>>`**.  
  Each **`ConsumerRecord`** has:
     - **topic**
     - **partition**
     - **offset**
     - **key**
     - **value**
     - timestamp, etc.

So: **consuming** = **subscribing** to a **topic** (by name), then **polling** the broker; the broker returns **messages** (as `ConsumerRecord`s) that were produced to that topic.

---

## 5. How the Test Runs (Step by Step)

**`KafkaProduceConsumeTest`** (`src/test/java/com/kafka/automation/KafkaProduceConsumeTest.java`)

| Step | Code | What happens |
|------|------|--------------|
| **Before each test** | `@BeforeMethod setUp()` | Creates `KafkaProducerHelper()` and `KafkaConsumerHelper(GROUP)`, then `consumer.subscribe(TOPIC)`. Producer and consumer both use `localhost:9092`. Consumer is subscribed to `automation-test-topic`. |
| **1** | `producer.send(TOPIC, key, value)` | Builds a record for topic `automation-test-topic` with key `"test-key"` and value `"Hello Kafka Automation"` and sends it to the broker. The broker appends it to the topic. |
| **2** | `sendFuture.get()` | Blocks until the send is acknowledged by the broker (so the message is in the topic before we poll). |
| **3** | `consumer.poll(Duration.ofSeconds(5))` | Consumer asks the broker for new records from `automation-test-topic`. The broker returns the record we just produced (and any others in the same fetch). |
| **4** | `assertFalse(records.isEmpty())` | Ensures we got at least one message. |
| **5** | `assertEquals(records.get(0).key(), key)` and `assertEquals(records.get(0).value(), value)` | Ensures the first record’s key and value match what we sent. |
| **After each test** | `@AfterMethod tearDown()` | Closes producer and consumer. |

So in one sentence: the test **produces** one message to a **topic** and then **consumes** from the same topic and checks that the **message** (key and value) is the one that was produced.

---

## 6. Summary

- **Topic**  
  A named log on the broker (e.g. `automation-test-topic`). Producers send to it; consumers subscribe to it. No separate “create topic” call in this test; the broker can auto-create the topic.

- **Producing**  
  `KafkaConfig` → `KafkaProducerHelper` → `ProducerRecord(topic, key, value)` → `producer.send(record)` → broker stores the message in the topic.

- **Consuming**  
  `KafkaConfig` → `KafkaConsumerHelper` → `consumer.subscribe(topic)` → `consumer.poll(timeout)` → broker returns `ConsumerRecord`s (key, value, partition, offset, etc.) from the topic.

- **Test**  
  One producer send, then one consumer poll; assert that the consumed record matches the produced key and value.

---

## 7. How to Run the Test

You’re ready to run the test class as long as **Kafka is running first**.

### 1. Start Kafka (one terminal, leave it open)

From the project root:

```bash
cd /path/to/kafka-event-driven-AutomationTesting
./scripts/kafka.sh server-start
```

(Replace `/path/to/` with your actual project path, e.g. `~/Documents/kafka-Automation/kafka-event-driven-AutomationTesting`.)

Wait until you see the broker logs (e.g. “Kafka Server started”).

### 2. Run the test (another terminal or IDE)

**Command line:**

```bash
cd /path/to/kafka-event-driven-AutomationTesting
mvn clean test
```

**IDE:**  
Run `KafkaProduceConsumeTest` as a TestNG test (e.g. right‑click the class → Run).
