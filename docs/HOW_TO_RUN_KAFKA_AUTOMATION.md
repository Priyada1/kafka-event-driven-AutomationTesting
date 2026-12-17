# Kafka automation framework: how to run and how it works

## What this framework does

The framework checks that Kafka works end to end: it sends messages to a topic and confirms the same messages come back out. It covers a plain text message, and a business event (an order) sent as JSON with headers. It is a Java project that uses Maven, TestNG, the Kafka client library (`kafka-clients` 3.7.0) and Jackson for JSON.

These files do the work:

| Part | File | Job |
| --- | --- | --- |
| Settings | `src/main/java/com/kafka/automation/config/KafkaConfig.java` | Holds the broker address (`localhost:9092`) and the producer and consumer settings |
| Producer helper | `src/main/java/com/kafka/automation/KafkaProducerHelper.java` | Sends a message (a key, a value and optional headers) to a topic; `sendJson` sends an event object as JSON |
| Consumer helper | `src/main/java/com/kafka/automation/KafkaConsumerHelper.java` | Reads messages from a topic, waits until the expected one arrives, and reads headers |
| JSON helper | `src/main/java/com/kafka/automation/KafkaJson.java` | Turns event objects into JSON and back; rejects JSON with unknown fields |
| Order event | `src/main/java/com/kafka/automation/model/OrderEvent.java` | Example business event: `orderId`, `customerId`, `amount`, `currency`, `status` |
| Broker choice | `src/test/java/com/kafka/automation/support/KafkaTestEnvironment.java` | Starts a Kafka container if Docker is available, otherwise uses `localhost:9092` |
| Text message test | `src/test/java/com/kafka/automation/KafkaProduceConsumeTest.java` | Sends, receives and checks one text message |
| Order event tests | `src/test/java/com/kafka/automation/OrderEventTest.java` | Sends an `OrderEvent` as JSON with headers and checks the object, the JSON fields and the headers |

**Key words used in this document**

- **Broker:** the Kafka server that stores messages. Here it runs on your own computer at `localhost:9092`.
- **Topic:** a named channel that messages are written to. The test uses `automation-test-topic`.
- **Key and value:** each message has a key (a label) and a value (the content).
- **Producer:** the code that sends messages. **Consumer:** the code that reads them.
- **Consumer group:** a name the consumer uses so Kafka can remember how far it has read.
- **Header:** a small name and value pair sent alongside a message, outside its value. Services use headers such as `correlationId` (to trace one request across services) and `eventType` (to know what kind of event it is without reading the value).

## What the Kafka broker does

The broker is the server in the middle: the producer sends messages to it, it stores them, and the consumer reads them from it. The producer and consumer never talk to each other directly, so the test cannot pass unless the broker is running.

```
KafkaProducerHelper ──send──► Broker (localhost:9092) ──poll──► KafkaConsumerHelper
                               stores automation-test-topic
                               remembers each group's position
```

| Job | What it means | Where you see it in this project |
| --- | --- | --- |
| Receives messages | Takes each message from a producer and adds it to the right topic | `KafkaProducerHelper.send(...)` |
| Stores them on disk | Keeps messages in order, even after they have been read | Stored in `/tmp/kraft-combined-logs`; messages from earlier runs stay in the topic |
| Organizes topics | Splits a topic into partitions and gives each message a numbered position (its offset) | Creates `automation-test-topic` on first use, which causes the one-time `UNKNOWN_TOPIC_OR_PARTITION` warning |
| Confirms writes | Replies only once the message is safely stored | `acks=all`; the test waits for this with `sendFuture.get()` |
| Serves consumers | Returns the messages after a given offset whenever a consumer polls | `pollUntil` polls every 0.5 seconds |
| Remembers each consumer group's position | Saves how far each group has read (its committed offset) | Why the test uses a new group every run: a reused group would start where the last run stopped |
| Manages the cluster | Keeps the cluster's own records, such as which topics exist | Runs in KRaft mode, so no separate Zookeeper server is needed |

This project runs a single broker on your own computer. In production there are usually three or more brokers, each holding copies of the data, so the others keep working if one fails.

## What KRaft is

KRaft is how Kafka keeps track of its own cluster without a separate system. The name comes from "Kafka Raft", after Raft, a standard method for getting several servers to agree on shared data.

Before KRaft, a Kafka cluster also needed **Zookeeper**, a separate program that kept the cluster's records: which brokers are running, which topics exist, and which broker leads each partition. With KRaft, some Kafka nodes act as **controllers** and keep those records themselves. One server can be both a broker and a controller, which is how this project runs.

| | Zookeeper mode | KRaft mode |
| --- | --- | --- |
| Programs to run | Kafka plus Zookeeper | Kafka only |
| Who keeps cluster records | Zookeeper | Kafka's own controllers |
| Setup | Two configs, two processes | One config, one process |
| Status | Deprecated, removed in Kafka 4.0 | Default since Kafka 3.3 |

How KRaft shows up in this project:

- `./scripts/kafka.sh server-start` uses `config/kraft/server.properties`, so the broker runs in KRaft mode with no Zookeeper.
- `install-kafka.sh` runs a one-time KRaft step, `kafka-storage.sh format` with a cluster ID. It prepares the storage folder `/tmp/kraft-combined-logs`. "Combined" means one process is both broker and controller.
- If `/tmp` is cleared, the broker will not start until that format step runs again (see the last row of [Troubleshooting](#troubleshooting)).

The test code is the same in both modes: it connects to `localhost:9092` either way.

## Before you start

You need Java and either Maven or IntelliJ IDEA. For Kafka itself you need **either** Docker (easiest) **or** the local Kafka install that a project script downloads for you.

| What | Version | How to check |
| --- | --- | --- |
| Java (JDK) | 11 or newer | `java -version` |
| Maven | 3.6 or newer (or run the test from IntelliJ) | `mvn -version` |
| Docker (option A) | Docker Desktop, Colima or any Docker engine | `docker info` |
| curl and tar (option B) | Any | Already on Mac and Linux |
| Internet access | Needed once | Downloads the Kafka image or Kafka 3.9.0 (about 120 MB) |

On Windows, use `scripts/kraft-setup.bat` and the steps in [KAFKA_SETUP_GUIDE.md](KAFKA_SETUP_GUIDE.md) instead of the `.sh` scripts.

## Choosing the broker: Docker or local

The tests pick a broker automatically, using [Testcontainers](https://testcontainers.com/):

- **Docker is running:** each test run starts a fresh Kafka container (`apache/kafka:3.9.0`, KRaft mode), uses it, and removes it at the end. Nothing to install or start by hand, and every run starts with an empty topic.
- **No Docker:** the tests use the local broker at `localhost:9092`, which you start yourself (steps below). The log says `Docker is not available, so no Kafka container was started`.

You can force a choice with `-Dkafka.mode` (or the `KAFKA_MODE` environment variable):

| Command | What it does |
| --- | --- |
| `mvn clean test` | `auto` (default): container if Docker is available, otherwise `localhost:9092` |
| `mvn clean test -Dkafka.mode=container` | Always use a container; fail if Docker is missing. Use this in CI |
| `mvn clean test -Dkafka.mode=external` | Never start a container; use `localhost:9092` |
| `mvn clean test -Dkafka.bootstrap.servers=host:9092` | Use the broker at that address (implies `external`) |

The code for this is in `src/test/java/com/kafka/automation/support/KafkaTestEnvironment.java`.

## How to run it

**With Docker running**, just run the tests: `mvn clean test`. The first run downloads the Kafka image, which takes a minute.

**Without Docker**, run these commands from the project folder. Step 1 is needed only the first time; after that, start at step 2.

1. **Install Kafka (first time only).** This downloads Kafka 3.9.0 into a `.kafka/` folder inside the project and prepares its storage.

   ```bash
   ./scripts/install-kafka.sh
   ```

   It ends with `Done. Start Kafka with:`.
2. **Start the Kafka broker.** Open a separate terminal and leave it running. It starts Kafka in KRaft mode, so Zookeeper is not needed.

   ```bash
   ./scripts/kafka.sh server-start
   ```

   Wait for the line `Kafka Server started`.
3. **Check the broker is reachable (optional).**

   ```bash
   nc -z localhost 9092 && echo "broker up"
   ```
4. **Run the test.** In a second terminal:

   ```bash
   mvn clean test
   ```

   Or, in IntelliJ, open `KafkaProduceConsumeTest.java` and click the green run arrow next to the class name.
5. **Read the result.** A pass ends with `Tests run: 5, Failures: 0, Errors: 0, Skipped: 0` and `BUILD SUCCESS` (1 text message test and 4 order event tests). The section "How the test checks the result" below shows the full expected output.
6. **Stop the broker when you are done.** Press `Ctrl+C` in the broker terminal, or run:

   ```bash
   ./scripts/kafka.sh server-stop
   ```

## How it works

Each test run sends one message with a unique key, then waits up to 30 seconds for that exact message to come back. TestNG runs these steps in order:

1. **Set up (`@BeforeMethod`).** The test gets the broker address from `KafkaTestEnvironment`, which starts a Kafka container on the first test if Docker is available. It then creates a producer and a consumer. The consumer gets a new group name for every run, `automation-test-group-<random id>`, so nothing remembered from earlier runs affects it. It then subscribes to `automation-test-topic`.
2. **Build the message.** The key is `test-key-<random id>`, unique to this run. The value is `Hello Kafka Automation`.
3. **Send it.** The producer sends the message to `automation-test-topic` on the chosen broker. The test waits until the broker confirms the message is stored (`acks=all`, up to 3 retries). If the topic does not exist yet, the broker creates it automatically.
4. **Receive it.** The consumer calls `pollUntil`, which asks the broker for new messages every 0.5 seconds. Because the group is new, it reads the topic from the oldest message (`auto.offset.reset=earliest`).
5. **Find the right message.** `pollUntil` skips any message whose key is not this run's key, such as messages left by earlier runs. It stops as soon as the matching key arrives, or after 30 seconds.
6. **Check it.** The test asserts that a message was found and that its key and value match what was sent.
7. **Clean up (`@AfterMethod`).** The producer and consumer are closed.

## Flow diagram

```mermaid
flowchart TD
    A["1. Test setup<br/>creates producer and consumer<br/>fresh consumer group per run"]
    B["2. Producer sends<br/>key: test-key-{random id}<br/>value: Hello Kafka Automation"]
    C[("3. Kafka broker localhost:9092<br/>topic: automation-test-topic<br/>stores the key and value")]
    D["4. Consumer pollUntil<br/>asks every 0.5 s, up to 30 s<br/>reads from the oldest message"]
    E{"5. Key matches?"}
    F["6. Test passes<br/>key and value match what was sent"]
    G["Test fails<br/>no matching key within 30 s"]

    A --> B --> C --> D --> E
    E -- "yes" --> F
    E -- "no: not this run's message, poll again" --> D
    D -- "timeout" --> G

    classDef broker fill:#e3edfb,stroke:#2f6fd6,stroke-width:2px,color:#111
    classDef pass fill:#e3f4e1,stroke:#2e9e3a,stroke-width:2px,color:#111
    classDef fail fill:#fbe4e4,stroke:#d63b3b,stroke-width:2px,color:#111
    class C broker
    class F pass
    class G fail
```

The message goes from the test to the topic and back to the consumer. The consumer keeps polling until it sees this run's key; if none arrives within 30 seconds, the test fails.

## How the test checks the result

The test passes only if the message it sent comes back with the same key and value within 30 seconds.

| Check | Expected | Fails when |
| --- | --- | --- |
| Send confirmed | The broker stores the message | The broker is down or unreachable |
| Message received | A message with this run's key arrives within 30 s | Nothing matching arrives in time: "Did not receive message with key … within PT30S" |
| Key matches | `test-key-<random id>` (the one just sent) | The key differs |
| Value matches | `Hello Kafka Automation` | The value differs |

The test also prints what it received. A passing run looks like this (the random id changes each run):

```text
consumer receives topic: automation-test-topic
consumer receives key: test-key-59ded2db-7883-4a91-8591-fe7910b97965
consumer receives value: Hello Kafka Automation

Total tests run: 1, Passes: 1, Failures: 0, Skips: 0
```

On the very first run you may also see a warning containing `UNKNOWN_TOPIC_OR_PARTITION`. That is normal: the topic did not exist yet, and the broker creates it within a second.

**Check by hand (optional).** With the broker running, you can list the stored messages and their keys:

```bash
./scripts/kafka.sh console-consumer --bootstrap-server localhost:9092 \
  --topic automation-test-topic --from-beginning \
  --property print.key=true --timeout-ms 5000
```

## Order event tests: JSON and headers

`OrderEventTest` tests what real services send: a business event as JSON, with headers. Each test sends an `OrderEvent` to `orders-test-topic`, using the order id as the message key so only that test's message matches.

The event looks like this on the topic:

| Part | Example |
| --- | --- |
| Key | `ord-<random id>` (the order id) |
| Value (JSON) | `{"orderId":"ord-…","customerId":"cust-42","amount":149.99,"currency":"USD","status":"PLACED"}` |
| Header `correlationId` | a random id per request, e.g. `188a52fb-6e4b-400e-b305-adf0908e1edb` |
| Header `eventType` | `OrderPlaced` |
| Header `contentType` | `application/json` |

| Test | What it checks | Fails when |
| --- | --- | --- |
| `orderEventArrivesUnchanged` | The JSON read back into an `OrderEvent` equals the one sent, and the key is the order id | Any field is lost or changed on the way |
| `orderEventMatchesJsonContract` | The JSON has exactly the fields `orderId`, `customerId`, `amount`, `currency`, `status`, in that order; `amount` is a number, not a string | A field is renamed, added, removed or changes type, which would break consumers |
| `headersArriveWithTheMessage` | `correlationId` comes back unchanged; `eventType` is `OrderPlaced`; `contentType` is `application/json`; a header that was not sent is missing | A header is dropped or changed |
| `unknownJsonFieldIsRejected` | JSON with an extra field (`discountCode`) is refused when read as an `OrderEvent` | The reader silently ignores fields it does not know |

A passing run prints lines like these:

```text
consumer receives order: OrderEvent{orderId=ord-d3cda8e4-…, customerId=cust-42, amount=149.99, currency=USD, status=PLACED}
consumer receives JSON: {"orderId":"ord-e5e87360-…","customerId":"cust-42","amount":149.99,"currency":"USD","status":"PLACED"}
consumer receives headers: correlationId=188a52fb-6e4b-400e-b305-adf0908e1edb, eventType=OrderPlaced, contentType=application/json
```

To see the stored events with their headers by hand:

```bash
./scripts/kafka.sh console-consumer --bootstrap-server localhost:9092 \
  --topic orders-test-topic --from-beginning \
  --property print.key=true --property print.headers=true --timeout-ms 5000
```

To add your own event type, copy `OrderEvent` (a class with a no-argument constructor, getters and setters), send it with `producer.sendJson(topic, key, event, headers)`, and read it back with `KafkaJson.fromJson(record.value(), YourEvent.class)`.

## Troubleshooting

| Problem | Likely cause | Fix |
| --- | --- | --- |
| `Kafka not found at …/.kafka` | Kafka is not installed yet | Run `./scripts/install-kafka.sh` |
| Install script stops with `Download failed` | No internet, or the download address is unavailable | Check your connection and run the script again |
| Tests fail within seconds with `No Kafka broker is reachable at localhost:9092` | No Docker, and the local broker is not running | Start it with `./scripts/kafka.sh server-start` and wait for `Kafka Server started`, or start Docker |
| A test fails with `Did not receive message with key …` | The broker is up but the message never arrived within 30 s | Check the broker log for errors; make sure the test and the consumer use the same topic |
| `Connection to node -1 (localhost:9092) could not be established` | Same as above, or the broker uses another port | Start the broker, or change `DEFAULT_BOOTSTRAP_SERVERS` in `KafkaConfig.java` |
| `Could not find a valid Docker environment` | `-Dkafka.mode=container` was used but Docker is not running | Start Docker (`docker info` should work), or drop the flag to fall back to the local broker |
| First Docker run is slow | The `apache/kafka:3.9.0` image is downloading | Wait; later runs reuse the image and start in a few seconds |
| `mvn: command not found` | Maven is not installed | Install Maven, or run the test from IntelliJ |
| IntelliJ cannot find `KafkaProducerHelper` | The project is not loaded as Maven | Right-click `pom.xml`, then Maven, then Reload Project |
| Broker will not start after a computer restart | Its storage in `/tmp/kraft-combined-logs` was cleared | Run `KAFKA_HOME=$PWD/.kafka ./scripts/kraft-setup.sh` once, then start the broker again |
