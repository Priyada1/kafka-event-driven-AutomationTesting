#!/usr/bin/env bash
#
# Download and install Apache Kafka (Mac / Linux) to a local directory.
# Then runs one-time KRaft format so Kafka is ready to start.
#
# Usage:
#   ./scripts/install-kafka.sh              # installs to <project-dir>/.kafka
#   KAFKA_HOME=/opt/kafka ./scripts/install-kafka.sh   # installs to /opt/kafka
#

set -e

KAFKA_VERSION="${KAFKA_VERSION:-3.9.0}"
SCALA_VERSION="${SCALA_VERSION:-2.13}"
ARCHIVE="kafka_${SCALA_VERSION}-${KAFKA_VERSION}.tgz"
DOWNLOAD_URL="https://archive.apache.org/dist/kafka/${KAFKA_VERSION}/${ARCHIVE}"

# Install directory: KAFKA_HOME or project root /.kafka
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PROJECT_ROOT="$(cd "$SCRIPT_DIR/.." && pwd)"
INSTALL_DIR="${KAFKA_HOME:-$PROJECT_ROOT/.kafka}"

echo "Kafka ${KAFKA_VERSION} will be installed to: $INSTALL_DIR"
echo "Download: $DOWNLOAD_URL"

if [ -d "$INSTALL_DIR" ] && [ -f "$INSTALL_DIR/bin/kafka-server-start.sh" ]; then
  echo "Kafka already exists at $INSTALL_DIR. Skipping download."
  echo "To reinstall, remove the directory first: rm -rf $INSTALL_DIR"
  export KAFKA_HOME="$INSTALL_DIR"
  echo ""
  echo "Run one-time KRaft setup (if not done yet):"
  echo "  export KAFKA_HOME=$INSTALL_DIR"
  echo "  ./scripts/kraft-setup.sh"
  echo ""
  echo "Start Kafka:"
  echo "  $INSTALL_DIR/bin/kafka-server-start.sh $INSTALL_DIR/config/kraft/server.properties"
  exit 0
fi

WORK_DIR="${INSTALL_DIR}.tmp.$$"
mkdir -p "$WORK_DIR"
cd "$WORK_DIR"

if [ ! -f "$ARCHIVE" ]; then
  echo "Downloading $ARCHIVE..."
  curl -fsSL -o "$ARCHIVE" "$DOWNLOAD_URL" || {
    echo "Download failed. Try manually: curl -OL $DOWNLOAD_URL"
    exit 1
  }
fi

echo "Extracting..."
tar -xzf "$ARCHIVE"
# Archive has one top-level dir, e.g. kafka_2.13-3.9.0
EXTRACTED_DIR=$(find . -maxdepth 1 -type d -name 'kafka_*' | head -1)
if [ -z "$EXTRACTED_DIR" ]; then
  echo "Unexpected archive layout"
  exit 1
fi
rm -rf "$INSTALL_DIR"
mv "$EXTRACTED_DIR" "$INSTALL_DIR"
cd "$PROJECT_ROOT"
rm -rf "$WORK_DIR"

export KAFKA_HOME="$INSTALL_DIR"
echo ""
echo "Kafka installed at: $KAFKA_HOME"
echo ""
echo "Running one-time KRaft format..."
"$KAFKA_HOME/bin/kafka-storage.sh" random-uuid > /tmp/kafka-uuid.$$.txt
KAFKA_CLUSTER_ID=$(tail -1 /tmp/kafka-uuid.$$.txt)
rm -f /tmp/kafka-uuid.$$.txt
echo "Cluster ID: $KAFKA_CLUSTER_ID"
"$KAFKA_HOME/bin/kafka-storage.sh" format -t "$KAFKA_CLUSTER_ID" -c "$KAFKA_HOME/config/kraft/server.properties"
echo ""
echo "Done. Start Kafka with:"
echo "  export KAFKA_HOME=$KAFKA_HOME"
echo "  \$KAFKA_HOME/bin/kafka-server-start.sh \$KAFKA_HOME/config/kraft/server.properties"
