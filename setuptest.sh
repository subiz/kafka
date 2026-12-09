#!/bin/sh
# Create a test topic with 8 partitions in the local docker container "kafka".
# Usage: ./setuptest.sh <topic>
set -e

if [ -z "$1" ]; then
	echo "usage: $0 <topic>" >&2
	exit 1
fi

# apache/kafka images keep the scripts in /opt/kafka/bin, bitnami ones in /opt/bitnami/kafka/bin
docker exec kafka sh -c '
	for dir in /opt/kafka/bin /opt/bitnami/kafka/bin; do
		if [ -x "$dir/kafka-topics.sh" ]; then
			exec "$dir/kafka-topics.sh" --create --topic "$1" --partitions 8 --replication-factor 1 --bootstrap-server localhost:9092
		fi
	done
	echo "kafka-topics.sh not found" >&2
	exit 1
' sh "$1"
