#!/bin/sh
# Creates the table topic of the sample table C_SalesOrganizationDEX (enabled with bol.sample.enabled=true).
# Environment: KAFKA_TOPICS (CLI invocation), BOOTSTRAP_SERVER, REPLICATION_FACTOR, PARTITIONS; defaults are the local stack.
set -eu
KAFKA_TOPICS="${KAFKA_TOPICS:-docker exec kafka kafka-topics}"
BOOTSTRAP_SERVER="${BOOTSTRAP_SERVER:-localhost:9092}"
REPLICATION_FACTOR="${REPLICATION_FACTOR:-1}"
PARTITIONS="${PARTITIONS:-3}"
$KAFKA_TOPICS --create --if-not-exists --bootstrap-server "$BOOTSTRAP_SERVER" --replication-factor "$REPLICATION_FACTOR" --partitions "$PARTITIONS" --config cleanup.policy=compact --topic "CPT_CSALESORGANIZATIONDEX"
