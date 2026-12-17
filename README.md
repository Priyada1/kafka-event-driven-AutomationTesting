# Kafka Event-Driven Automation Testing

Java-based Kafka automation using **Apache Kafka** and **TestNG**, with support for both **Zookeeper** and **KRaft** brokers.

New here? Start with **[docs/HOW_TO_RUN_KAFKA_AUTOMATION.md](docs/HOW_TO_RUN_KAFKA_AUTOMATION.md)**: step-by-step run instructions, how the test flows, how it verifies the result, and a flow diagram.

## Prerequisites

- **Java 11+**
- **Maven 3.6+**
- A running Kafka broker (see [Kafka Setup Guide](docs/KAFKA_SETUP_GUIDE.md))

**IDE (IntelliJ / Cursor):** If `KafkaProducerHelper` or other project classes don’t resolve, load the project as Maven: **right‑click `pom.xml` → Maven → Reload Project**. Ensure **`src/main/java`** is marked as **Sources** and **`src/test/java`** as **Test Sources**.

## Project Structure

```
kafka-event-driven-AutomationTesting/
├── docs/
│   └── KAFKA_SETUP_GUIDE.md   # Kafka installation & run (Windows/Linux/Mac, Zookeeper + KRaft)
├── src/
│   ├── main/
│   │   ├── java/com/kafka/automation/
│   │   │   ├── config/
│   │   │   │   └── KafkaConfig.java
│   │   │   ├── KafkaProducerHelper.java
│   │   │   └── KafkaConsumerHelper.java
│   │   └── resources/
│   │       └── logback.xml
│   └── test/
│       └── java/com/kafka/automation/
│           └── KafkaProduceConsumeTest.java
├── pom.xml
└── README.md
```

## Kafka Setup

1. Follow **[docs/KAFKA_SETUP_GUIDE.md](docs/KAFKA_SETUP_GUIDE.md)** to install and start Kafka (KRaft or Zookeeper).
2. Ensure the broker is reachable at `localhost:9092` (or set `bootstrap.servers` in code/config).

## Build & Run Tests

**With Docker running:** just run `mvn clean test`. Testcontainers starts a throwaway Kafka (`apache/kafka:3.9.0`) for the run and removes it afterwards.

**Without Docker,** the tests fall back to a local broker at `localhost:9092`:

**1. Start Kafka** (in a separate terminal; leave it running):

```bash
cd /path/to/kafka-event-driven-AutomationTesting
./scripts/kafka.sh server-start
```

Or, if you use `KAFKA_HOME`: `$KAFKA_HOME/bin/kafka-server-start.sh $KAFKA_HOME/config/kraft/server.properties`

**2. Run the test class:**

```bash
mvn clean test
```

Or run `KafkaProduceConsumeTest` from your IDE (TestNG). The test produces a message and consumes it via `localhost:9092`.

Choose the broker with `-Dkafka.mode=auto|container|external` (default `auto`), or point at any broker with `-Dkafka.bootstrap.servers=host:port`. Use `-Dkafka.mode=container` in CI so a missing Docker fails the build instead of falling back. Details: [docs/HOW_TO_RUN_KAFKA_AUTOMATION.md](docs/HOW_TO_RUN_KAFKA_AUTOMATION.md#choosing-the-broker-docker-or-local).

## Usage

- **KafkaProducerHelper**: send String key/value messages to a topic, optionally with headers; `sendJson` sends an event object as JSON.
- **KafkaConsumerHelper**: subscribe to a topic, poll until an expected record arrives (`pollUntil`), and read headers (`header`).
- **KafkaJson**: convert event objects to JSON and back; rejects unknown fields so contract changes fail tests.
- **OrderEvent**: example business event used by `OrderEventTest` (JSON value plus `correlationId`, `eventType` and `contentType` headers).
- **KafkaConfig**: shared producer/consumer settings; works with both Zookeeper and KRaft.

Tests are written with **TestNG** (`@Test`, `@BeforeMethod`, `@AfterMethod`). Run with `mvn test` or via your IDE’s TestNG support.

## License

Apache 2.0 (or your chosen license).
