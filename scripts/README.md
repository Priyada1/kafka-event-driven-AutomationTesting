# Kafka scripts

## Install Kafka (Mac / Linux)

If Kafka is not installed, run from the project root:

```bash
./scripts/install-kafka.sh
```

This downloads Apache Kafka 3.9.0 from the Apache archive, extracts it to **`.kafka/`** in the project directory, and runs the one-time KRaft format. No Homebrew or manual download needed.

To install to a different directory:

```bash
KAFKA_HOME=/opt/kafka ./scripts/install-kafka.sh
```

---

## Where is Kafka installed?

After running `install-kafka.sh`, Kafka is at **`<project-root>/.kafka`** (or the path you set with `KAFKA_HOME`).

| Source | Path |
|--------|------|
| Project script | `<project-dir>/.kafka` |
| Homebrew (Mac) | `$(brew --prefix kafka)` (e.g. `/opt/homebrew/opt/kafka`) |
| Manual extract | e.g. `~/kafka`, `/opt/kafka`, `C:\kafka` |

- **Check:** `KAFKA_HOME/bin` should contain `kafka-server-start.sh` (Mac/Linux) or `kafka-server-start.bat` in `bin\windows` (Windows).

### Use the wrapper (no need to set KAFKA_HOME)

From the **project root**, you can run Kafka commands without setting `KAFKA_HOME`:

```bash
# List topics
./scripts/kafka.sh topics --list --bootstrap-server localhost:9092

# Start Kafka broker (KRaft)
./scripts/kafka.sh server-start
```

The wrapper uses the project’s `.kafka` directory automatically.

---

## One-time KRaft setup (if you didn’t use install-kafka.sh)

Run **once** before the first time you start Kafka with KRaft.

### Mac / Linux

```bash
# Set your Kafka install path
export KAFKA_HOME=~/kafka
# or: export KAFKA_HOME=/opt/kafka

# From project root
chmod +x scripts/kraft-setup.sh
./scripts/kraft-setup.sh
```

### Windows (Command Prompt)

```bat
set KAFKA_HOME=C:\kafka
scripts\kraft-setup.bat
```

### After setup

Start Kafka (in its own terminal):

- **Mac/Linux:** `$KAFKA_HOME/bin/kafka-server-start.sh $KAFKA_HOME/config/kraft/server.properties`
- **Windows:** `%KAFKA_HOME%\bin\windows\kafka-server-start.bat %KAFKA_HOME%\config\kraft\server.properties`
