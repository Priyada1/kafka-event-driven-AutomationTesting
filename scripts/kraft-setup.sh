#!/usr/bin/env bash
#
# One-time KRaft setup for Apache Kafka (Mac / Linux).
# Run this once before starting Kafka with config/kraft/server.properties.
#
# Set KAFKA_HOME to your Kafka install directory, e.g.:
#   export KAFKA_HOME=~/kafka
#   export KAFKA_HOME=/opt/kafka
# Then run: ./scripts/kraft-setup.sh
#

set -e

if [ -z "$KAFKA_HOME" ]; then
  echo "KAFKA_HOME is not set. Using default: \$HOME/kafka"
  KAFKA_HOME="${HOME}/kafka"
fi

if [ ! -d "$KAFKA_HOME" ]; then
  echo "Error: Kafka directory not found: $KAFKA_HOME"
  echo "  - Install Kafka and extract it to a directory (e.g. ~/kafka or /opt/kafka)"
  echo "  - Set KAFKA_HOME to that directory: export KAFKA_HOME=/path/to/kafka"
  exit 1
fi

BIN="$KAFKA_HOME/bin"
STORAGE="$BIN/kafka-storage.sh"
CONFIG="$KAFKA_HOME/config/kraft/server.properties"

if [ ! -f "$STORAGE" ]; then
  echo "Error: kafka-storage.sh not found at $STORAGE"
  echo "  Check that KAFKA_HOME points to the Kafka root (containing bin/ and config/)."
  exit 1
fi

if [ ! -f "$CONFIG" ]; then
  echo "Error: KRaft config not found at $CONFIG"
  exit 1
fi

echo "Using KAFKA_HOME=$KAFKA_HOME"
echo "Generating cluster ID..."
KAFKA_CLUSTER_ID=$("$STORAGE" random-uuid | tail -1)
echo "Cluster ID: $KAFKA_CLUSTER_ID"
echo "Formatting storage..."
"$STORAGE" format -t "$KAFKA_CLUSTER_ID" -c "$CONFIG"
echo "KRaft one-time setup complete. Start Kafka with:"
echo "  $BIN/kafka-server-start.sh $CONFIG"
