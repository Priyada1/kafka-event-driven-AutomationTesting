# Kafka Setup Guide (Windows / Linux / Mac)

This guide provides step-by-step instructions for setting up Apache Kafka on Windows, Linux, or macOS. Kafka requires **Java 8 or higher**. You can run Kafka either with **Zookeeper** (legacy) or **KRaft** (recommended; no Zookeeper).

---

## 1. Install Java (at least version 8)

Ensure Java 8 or higher is installed.

- **Check:** `java -version`
- **Download:** [Oracle JDK](https://www.oracle.com/java/technologies/downloads/) or [Adoptium (Eclipse Temurin)](https://adoptium.net/)

---

## 2. Download and Extract Kafka

1. Go to the [Apache Kafka download page](https://kafka.apache.org/downloads).
2. Download the binary for your OS (e.g. **Scala 2.13** or **3.x**).
3. Extract the archive to a folder, for example:
   - **Windows:** `C:\kafka`
   - **Linux/Mac:** `~/kafka` or `/opt/kafka`

---

## 3. Navigate to the Kafka Bin Directory

| OS      | Path (from Kafka root) |
|---------|-------------------------|
| Windows | `bin\windows\`          |
| Linux/Mac | `bin/`               |

**Windows (Command Prompt / PowerShell):**
```bat
cd C:\kafka\bin\windows
```

**Linux / Mac:**
```bash
cd ~/kafka/bin
# or
cd /opt/kafka/bin
```

---

## 4. Choose: Zookeeper (old) or KRaft (new)

### 4.a. Start Zookeeper (old way)

Kafka can use Zookeeper for cluster coordination. Start Zookeeper first, then Kafka.

**Windows:**
```bat
zookeeper-server-start.bat ../../config/zookeeper.properties
```

**Linux / Mac:**
```bash
./zookeeper-server-start.sh ../config/zookeeper.properties
```

Keep this terminal open. In a **new terminal**, continue to step 5.a.

---

### 4.b. KRaft (recommended)

KRaft removes the need for Zookeeper; Kafka manages metadata and leader election via the Raft protocol.

**One-time setup – generate cluster ID and format storage:**

**Windows (Command Prompt):**
```bat
cd C:\kafka\bin\windows
kafka-storage.bat random-uuid
```
Copy the printed UUID (e.g. `AbCdEfGhIjKlMnOpQrStUv`), then:
```bat
set KAFKA_CLUSTER_ID=AbCdEfGhIjKlMnOpQrStUv
kafka-storage.bat format -t %KAFKA_CLUSTER_ID% -c ../../config/kraft/server.properties
```

**Windows (PowerShell):**
```powershell
cd C:\kafka\bin\windows
$uuid = (.\kafka-storage.bat random-uuid | Select-Object -Last 1).Trim()
$env:KAFKA_CLUSTER_ID = $uuid
.\kafka-storage.bat format -t $env:KAFKA_CLUSTER_ID -c ../../config/kraft/server.properties
```

**Linux / Mac:**
```bash
cd ~/kafka/bin   # or your Kafka bin path
./kafka-storage.sh random-uuid
```
Copy the printed UUID, then:
```bash
export KAFKA_CLUSTER_ID=AbCdEfGhIjKlMnOpQrStUv   # use your UUID
./kafka-storage.sh format -t $KAFKA_CLUSTER_ID -c ../config/kraft/server.properties
```

After this one-time format, you only need to start the Kafka server (step 5.b). No Zookeeper process is required.

---

## 5. Start Kafka Server

### 5.a. Start Kafka (old way – with Zookeeper)

Use this only if you started Zookeeper in step 4.a. From the same `bin\windows` or `bin` directory:

**Windows:**
```bat
kafka-server-start.bat ../../config/server.properties
```

**Linux / Mac:**
```bash
./kafka-server-start.sh ../config/server.properties
```

---

### 5.b. Start Kafka (new way – with KRaft)

Use this if you set up KRaft in step 4.b.

**Windows:**
```bat
kafka-server-start.bat ../../config/kraft/server.properties
```

**Linux / Mac:**
```bash
./kafka-server-start.sh ../config/kraft/server.properties
```

---

## Quick reference

| Step | Zookeeper (old) | KRaft (new) |
|------|------------------|-------------|
| 4    | Start Zookeeper  | Run `random-uuid`, set `KAFKA_CLUSTER_ID`, then `format` |
| 5    | Start Kafka with `config/server.properties` | Start Kafka with `config/kraft/server.properties` |

---

## 6. How to check Kafka is running

Use any of these from a **new terminal** (Kafka must stay running in its own terminal).

### Option A: List topics (simplest)

If the broker is up, this connects to `localhost:9092` and returns (possibly an empty list):

**Windows:**
```bat
cd C:\kafka\bin\windows
kafka-topics.bat --list --bootstrap-server localhost:9092
```

**Linux / Mac:**
```bash
cd ~/kafka/bin
./kafka-topics.sh --list --bootstrap-server localhost:9092
```

- **Success:** You see a list of topic names (or nothing). No error = Kafka is running.
- **Failure:** Connection refused / timeout = broker not running or wrong host/port.

### Option B: Describe cluster (KRaft)

**Windows:**
```bat
kafka-metadata.bat --bootstrap-server localhost:9092 describe --topic test-topic
```

**Linux / Mac:**
```bash
./kafka-metadata.sh --bootstrap-server localhost:9092 describe --topic test-topic
```

(Replace `test-topic` with any topic, or create one first.)

### Option C: Check if port 9092 is in use

Kafka’s default port is **9092**.

**Windows (PowerShell):**
```powershell
netstat -an | findstr 9092
```

**Linux / Mac:**
```bash
lsof -i :9092
# or
ss -tlnp | grep 9092
```

If you see a LISTEN entry for `9092`, a process (likely Kafka) is listening.

---

## 7. Verify (create topic and list)

With Kafka running (and Zookeeper if using the old way), create a topic and list it:

**Windows:**
```bat
kafka-topics.bat --create --topic test-topic --bootstrap-server localhost:9092 --partitions 1 --replication-factor 1
kafka-topics.bat --list --bootstrap-server localhost:9092
```

**Linux / Mac:**
```bash
./kafka-topics.sh --create --topic test-topic --bootstrap-server localhost:9092 --partitions 1 --replication-factor 1
./kafka-topics.sh --list --bootstrap-server localhost:9092
```

If `test-topic` appears in the list, Kafka is set up correctly. You can use **bootstrap server** `localhost:9092` in this project’s Java automation tests.
