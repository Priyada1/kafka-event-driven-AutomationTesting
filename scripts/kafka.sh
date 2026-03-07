#!/usr/bin/env bash
#
# Run Kafka bin scripts without setting KAFKA_HOME yourself.
# Uses project .kafka if KAFKA_HOME is not set.
#
# Usage:
#   ./scripts/kafka.sh topics --list --bootstrap-server localhost:9092
#   ./scripts/kafka.sh server-start ../config/kraft/server.properties
#
set -e
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PROJECT_ROOT="$(cd "$SCRIPT_DIR/.." && pwd)"
export KAFKA_HOME="${KAFKA_HOME:-$PROJECT_ROOT/.kafka}"

if [ ! -d "$KAFKA_HOME" ] || [ ! -f "$KAFKA_HOME/bin/kafka-topics.sh" ]; then
  echo "Kafka not found at $KAFKA_HOME. Run: ./scripts/install-kafka.sh"
  exit 1
fi

CMD="$1"
shift
SCRIPT="$KAFKA_HOME/bin/kafka-$CMD.sh"
if [ ! -f "$SCRIPT" ]; then
  echo "No such script: $SCRIPT"
  exit 1
fi
# Default server-start to KRaft config if no args
if [ "$CMD" = "server-start" ] && [ $# -eq 0 ]; then
  set -- "$KAFKA_HOME/config/kraft/server.properties"
fi
exec "$SCRIPT" "$@"
