# kafka

Thin wrapper around [IBM/sarama](https://github.com/IBM/sarama) used by Subiz services to publish to and consume from Kafka.

- **Consume**: consumer group with per-key ordering, parallelism across keys and safe offset commits (only offsets whose message and all previous messages were handled get committed).
- **Publish**: shared sync producers with retries.

```sh
go get github.com/subiz/kafka
```

## Usage

`broker` is a single address or a comma-separated list, e.g. `kafka-1:9092,kafka-2:9092`.

### Publish

```go
ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
defer cancel()

// partition chosen by hashing the key (an empty key picks a random partition)
partition, offset, err := kafka.PublishContext(ctx, "kafka-1:9092", "user-event-0", msg, userID)

// explicit partition
partition, offset, err = kafka.PublishToPartitionContext(ctx, "kafka-1:9092", "user-event-0", msg, 3, userID)
if err != nil {
	return err
}
```

- `msg` must be a `proto.Message`, `[]byte` or `string`.
- One producer is shared per broker (and per mode: hashed / manual partition, default / `Durable`), created on the first publish. While the broker is unreachable, publishing waits and retries until the producer can be created or `ctx` is done; publishers of other brokers are not blocked.
- Transient errors are retried up to 10 times, 5 seconds apart, or until `ctx` is done. Errors that cannot succeed on retry (message larger than 10MB, invalid partition, ...) are returned immediately. The returned error wraps the sarama error, so `errors.Is(err, sarama.ErrMessageSizeTooLarge)` and `errors.Is(err, context.DeadlineExceeded)` work.
- `Publish` and `PublishToPartition` are deprecated: they do the same with no deadline and return `(-1, -1)` instead of an error.

Options, appended after the key:

```go
// e.g. a form submission in an HTTP handler: must not be lost, answer 503 at once on failure
_, _, err := kafka.PublishContext(ctx, broker, topic, submission, submission.Id, kafka.Durable(), kafka.MaxAttempts(1))
```

- `Durable()`: the message is acknowledged once every in-sync replica has it (`acks=all`) and the producer is idempotent, so sarama's internal retries cannot write it twice. Without it, only the partition leader acknowledges the message, which is lost if the leader dies before replicating it. Durable sends are slower (they wait for replication, one request in flight per broker), so keep high-volume topics that can afford a loss on the default. Durable messages use their own producer.
- `MaxAttempts(n)`: try creating the producer and sending the message at most `n` times. `MaxAttempts(1)` fails fast, which suits request handlers whose client retries; sarama still retries a send internally (up to 10 times, 100ms apart), e.g. during a leader change.
- Sarama does not take a context while it connects, so the producer is created in the background: a caller whose `ctx` is done returns at once, and the producer, once created, is kept for the next publish.

### Consume

```go
consumer, err := kafka.Consume("kafka-1:9092", "search-1", "user-event-0",
	func(partition int32, offset int64, data []byte, key string) {
		// handle the message. The offset is committed when this function returns
	})
if err != nil {
	return err
}
defer consumer.Close()
```

Use `ConsumeAsync` to commit yourself, e.g. when the work finishes in another goroutine:

```go
type job struct {
	partition int32
	offset    int64
	data      []byte
}
jobs := make(chan job, 100)
consumer, err := kafka.ConsumeAsync(broker, group, topic, func(partition int32, offset int64, data []byte, key string) {
	jobs <- job{partition, offset, data}
})
if err != nil {
	return err
}
go func() {
	for j := range jobs {
		process(j.data)
		consumer.Commit(j.partition, j.offset)
	}
}()
```

Semantics:

- **At-least-once.** A message may be handled again after a crash, a restart or a rebalance. Handlers must be idempotent.
- Messages with the **same key are handled one by one, in order**. Different keys are handled concurrently.
- Messages **without a key** have no ordering guarantee; they are spread over 32 parallel lanes per partition.
- Offsets are committed every 3 seconds, up to the highest offset such that every message before it has been committed with `Commit`.
- `Commit` never blocks. A commit for a partition that is no longer assigned to this consumer (after a rebalance or `Close`) is dropped, the message will be delivered again.
- After a rebalance, queued messages of a partition this consumer lost are skipped instead of being handled by two consumers.
- Partitions added to the topic while running are picked up at the next rebalance.
- Alerts (via `log.Track`): `slow-kafka` when a handler runs longer than 5 minutes, `kafka-lag` when the group lags more than 50,000 messages on a partition.

### Shutdown

`Close()` stops handling new messages, waits up to 30 seconds for the running handlers to return, commits the handled offsets and leaves the consumer group. Queued messages that have not started are not handled, they will be delivered again. `Close` can be called many times; `CloseAsync()` does the same without waiting.

The package does not catch `SIGINT`/`SIGTERM`. To shut down gracefully, handle the signal in your service and call `Close()`:

```go
sig := make(chan os.Signal, 1)
signal.Notify(sig, syscall.SIGINT, syscall.SIGTERM)
<-sig
consumer.Close()
```

### Kafka version

All clients speak protocol version `sarama.V3_3_1_0` by default. To talk to an older cluster, set it once at startup before the first `Publish` / `Consume`:

```go
kafka.KafkaVersion = sarama.V2_8_0_0
```

## Development

Unit tests (no Kafka needed):

```sh
go test -race -run 'Publish|IsRetriable|SplitBrokers|QueueKey|TestConsumer(Commit|Partition|Close)' .
```

Integration tests need a Kafka broker in a docker container named `kafka`, listening on `127.0.0.1:9092`. Each test creates its own topic with 8 partitions using [`setuptest.sh`](./setuptest.sh).

```sh
go test -v -timeout 25m -run 'TestConsumer(Normal|CrashingConsumer)' .
```

## Ops notes

### Install Java
```sh
sudo apt install openjdk-19-jdk
update-alternatives --config java
```

### Download Kafka
Download the [Kafka 3.3.1](https://www.apache.org/dyn/closer.cgi?path=/kafka/3.3.1/kafka_2.13-3.3.1.tgz) release and extract it:
```sh
wget https://dlcdn.apache.org/kafka/3.3.1/kafka_2.13-3.3.1.tgz
tar -xzf kafka_2.13-3.3.1.tgz
sudo mv kafka_2.13-3.3.1 /opt/kafka
cd /opt/kafka
```

### Install Kafka KRaft
Generate a cluster UUID (the current cluster uses `Pyi9Id7fRSWlmId_KU07LQ`):
```sh
KAFKA_CLUSTER_ID="$(bin/kafka-storage.sh random-uuid)"
```

Format log directories:
```sh
KAFKA_CLUSTER_ID=Pyi9Id7fRSWlmId_KU07LQ
/opt/kafka/bin/kafka-storage.sh format -t $KAFKA_CLUSTER_ID -c /opt/kafka/config/kraft/server.properties
```

Start the Kafka server:
```sh
bin/kafka-server-start.sh config/kraft/server.properties
```

### Configure Kafka
Edit `/opt/kafka/config/server.properties`:
- change `broker.id=0` to `broker.id=1`
- change `num.partitions=1` to `num.partitions=50`
- add `listeners=PLAINTEXT://kafka-1:9092`
- add `advertised.listeners=PLAINTEXT://kafka-1:9092`

Also edit `/opt/kafka/config/kraft/server.properties`:
```properties
advertised.listeners=PLAINTEXT://kafka-1:9092
log.dirs=/var/log/kraft-combined-logs
num.partitions=50
```

### Create a systemd service
Create `/etc/systemd/system/kafka.service`:
```ini
[Service]
Type=simple
User=root

ExecStart=/bin/sh -c '/opt/kafka/bin/kafka-server-start.sh /opt/kafka/config/kraft/server.properties > /opt/kafka/kafka.log 2>&1'
ExecStop=/opt/kafka/bin/kafka-server-stop.sh
Restart=on-abnormal

[Install]
WantedBy=multi-user.target
```

Start Kafka now and on boot:
```sh
systemctl enable kafka
systemctl start kafka
```

### Testing the broker
Create a topic:
```sh
/opt/kafka/bin/kafka-topics.sh --create --topic foo --partitions 1 --replication-factor 1 --bootstrap-server kafka-1:9092
```

Describe a topic (run any `kafka-*.sh` script without arguments to see all options):
```sh
/opt/kafka/bin/kafka-topics.sh --describe --topic quickstart-events --bootstrap-server localhost:9092
```

Write events into the topic:
```sh
/opt/kafka/bin/kafka-console-producer.sh --topic quickstart-events --bootstrap-server localhost:9092
```

Read events:
```sh
/opt/kafka/bin/kafka-console-consumer.sh --topic quickstart-events --from-beginning --bootstrap-server localhost:9092
```

### Common commands
List topics:
```sh
/opt/kafka/bin/kafka-topics.sh --list --bootstrap-server kafka-1:9092
```

List all consumer groups:
```sh
/opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 --list
```

Describe a consumer group:
```sh
/opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 --describe --group search-1
```

Inside docker, list all topics:
```sh
docker exec kafka /opt/kafka/bin/kafka-topics.sh --list --bootstrap-server localhost:9092
```

Delete all topics prefixed with `test`:
```sh
docker exec -w /opt/kafka/bin -it kafka bash -c "for topic in \$(./kafka-topics.sh --bootstrap-server localhost:9092 --list | grep '^test'); do ./kafka-topics.sh --bootstrap-server localhost:9092 --delete --topic \$topic; done"
```

## Production topics

Commands used to create and configure the production topics, kept for reference.
Check `--bootstrap-server` before re-running one: the commands target both `kafka-1` and `kafkaatm`.

```sh
/opt/kafka/bin/kafka-topics.sh --create --topic search-index-0 --partitions 50 --replication-factor 1 --bootstrap-server kafka-1:9092
/opt/kafka/bin/kafka-topics.sh --create --topic search-index-1 --partitions 50 --replication-factor 1 --bootstrap-server kafka-1:9092
/opt/kafka/bin/kafka-topics.sh --create --topic search-index-2 --partitions 50 --replication-factor 1 --bootstrap-server kafka-1:9092
/opt/kafka/bin/kafka-topics.sh --create --topic search-index-3 --partitions 50 --replication-factor 1 --bootstrap-server kafka-1:9092
/opt/bitnami/kafka/bin/kafka-topics.sh --create --topic search-index-4 --partitions 50 --replication-factor 1 --bootstrap-server kafkaatm:9094

/opt/kafka/bin/kafka-topics.sh --create --topic lead-index-0 --partitions 50 --replication-factor 1 --bootstrap-server kafka-1:9092
/opt/kafka/bin/kafka-topics.sh --create --topic lead-index-1 --partitions 50 --replication-factor 1 --bootstrap-server kafka-1:9092
/opt/kafka/bin/kafka-topics.sh --create --topic lead-index-2 --partitions 50 --replication-factor 1 --bootstrap-server kafka-1:9092
/opt/kafka/bin/kafka-topics.sh --create --topic lead-index-3 --partitions 50 --replication-factor 1 --bootstrap-server kafka-1:9092
/opt/kafka/bin/kafka-topics.sh --create --topic lead-index-4 --partitions 50 --replication-factor 1 --bootstrap-server kafka-1:9092
/opt/kafka/bin/kafka-topics.sh --create --topic lead-index-5 --partitions 50 --replication-factor 1 --bootstrap-server kafka-1:9092
/opt/kafka/bin/kafka-topics.sh --create --topic lead-index-6 --partitions 50 --replication-factor 1 --bootstrap-server kafka-1:9092
/opt/kafka/bin/kafka-topics.sh --create --topic lead-index-7 --partitions 50 --replication-factor 1 --bootstrap-server kafka-1:9092
/opt/kafka/bin/kafka-topics.sh --create --topic lead-index-8 --partitions 50 --replication-factor 1 --bootstrap-server kafka-1:9092
/opt/kafka/bin/kafka-topics.sh --create --topic lead-index-9 --partitions 50 --replication-factor 1 --bootstrap-server kafka-1:9092

/opt/kafka/bin/kafka-topics.sh --create --topic user-index-0 --partitions 50 --replication-factor 1 --bootstrap-server kafka-1:9092
/opt/kafka/bin/kafka-topics.sh --create --topic user-index-1 --partitions 50 --replication-factor 1 --bootstrap-server kafka-1:9092
/opt/kafka/bin/kafka-topics.sh --create --topic user-index-2 --partitions 50 --replication-factor 1 --bootstrap-server kafka-1:9092
/opt/kafka/bin/kafka-topics.sh --create --topic user-index-3 --partitions 50 --replication-factor 1 --bootstrap-server kafka-1:9092
/opt/kafka/bin/kafka-topics.sh --create --topic user-index-4 --partitions 50 --replication-factor 1 --bootstrap-server kafka-1:9092
/opt/kafka/bin/kafka-topics.sh --create --topic user-index-5 --partitions 50 --replication-factor 1 --bootstrap-server kafka-1:9092
/opt/kafka/bin/kafka-topics.sh --create --topic user-index-6 --partitions 50 --replication-factor 1 --bootstrap-server kafka-1:9092
/opt/kafka/bin/kafka-topics.sh --create --topic user-index-7 --partitions 50 --replication-factor 1 --bootstrap-server kafka-1:9092
/opt/kafka/bin/kafka-topics.sh --create --topic user-index-8 --partitions 50 --replication-factor 1 --bootstrap-server kafka-1:9092
/opt/kafka/bin/kafka-topics.sh --create --topic user-index-9 --partitions 50 --replication-factor 1 --bootstrap-server kafka-1:9092

/opt/kafka/bin/kafka-topics.sh --create --topic user-updated-0 --partitions 50 --replication-factor 1 --bootstrap-server kafka-1:9092
/opt/kafka/bin/kafka-topics.sh --create --topic user-updated-1 --partitions 50 --replication-factor 1 --bootstrap-server kafka-1:9092
/opt/kafka/bin/kafka-topics.sh --create --topic user-updated-2 --partitions 50 --replication-factor 1 --bootstrap-server kafka-1:9092
/opt/kafka/bin/kafka-topics.sh --create --topic user-updated-3 --partitions 50 --replication-factor 1 --bootstrap-server kafka-1:9092
/opt/kafka/bin/kafka-topics.sh --create --topic user-updated-4 --partitions 50 --replication-factor 1 --bootstrap-server kafka-1:9092
/opt/kafka/bin/kafka-topics.sh --create --topic user-updated-5 --partitions 50 --replication-factor 1 --bootstrap-server kafka-1:9092
/opt/kafka/bin/kafka-topics.sh --create --topic user-updated-6 --partitions 50 --replication-factor 1 --bootstrap-server kafka-1:9092
/opt/kafka/bin/kafka-topics.sh --create --topic user-updated-7 --partitions 50 --replication-factor 1 --bootstrap-server kafka-1:9092
/opt/kafka/bin/kafka-topics.sh --create --topic user-updated-8 --partitions 50 --replication-factor 1 --bootstrap-server kafka-1:9092
/opt/kafka/bin/kafka-topics.sh --create --topic user-updated-9 --partitions 50 --replication-factor 1 --bootstrap-server kafka-1:9092

/opt/kafka/bin/kafka-topics.sh --create --topic scheduler --partitions 50 --replication-factor 1 --bootstrap-server kafka-1:9092

/opt/kafka/bin/kafka-topics.sh --create --topic test --partitions 2 --replication-factor 1 --bootstrap-server kafka-1:9092

/opt/kafka/bin/kafka-topics.sh --create --topic scheduler --partitions 50 --replication-factor 1 --bootstrap-server kafka-1:9092

/opt/kafka/bin/kafka-topics.sh --create --topic credit-spend-log --partitions 50 --replication-factor 1 --bootstrap-server kafka-1:9092

/opt/kafka/bin/kafka-topics.sh --create --topic scheduler-convo-0 --partitions 1 --replication-factor 1 --bootstrap-server kafka-1:9092
/opt/kafka/bin/kafka-topics.sh --create --topic scheduler-convo-1 --partitions 1 --replication-factor 1 --bootstrap-server kafka-1:9092
/opt/kafka/bin/kafka-topics.sh --create --topic scheduler-convo-2 --partitions 1 --replication-factor 1 --bootstrap-server kafka-1:9092
/opt/kafka/bin/kafka-topics.sh --create --topic scheduler-convo-3 --partitions 1 --replication-factor 1 --bootstrap-server kafka-1:9092
/opt/kafka/bin/kafka-topics.sh --create --topic scheduler-convo-4 --partitions 1 --replication-factor 1 --bootstrap-server kafka-1:9092
/opt/kafka/bin/kafka-topics.sh --create --topic scheduler-convo-5 --partitions 1 --replication-factor 1 --bootstrap-server kafka-1:9092
/opt/kafka/bin/kafka-topics.sh --create --topic scheduler-convo-6 --partitions 1 --replication-factor 1 --bootstrap-server kafka-1:9092
/opt/kafka/bin/kafka-topics.sh --create --topic scheduler-convo-7 --partitions 1 --replication-factor 1 --bootstrap-server kafka-1:9092

/opt/kafka/bin/kafka-topics.sh --create --topic scheduler-task-0 --partitions 1 --replication-factor 1 --bootstrap-server kafka-1:9092
/opt/kafka/bin/kafka-topics.sh --create --topic scheduler-task-1 --partitions 1 --replication-factor 1 --bootstrap-server kafka-1:9092
/opt/kafka/bin/kafka-topics.sh --create --topic scheduler-task-2 --partitions 1 --replication-factor 1 --bootstrap-server kafka-1:9092
/opt/kafka/bin/kafka-topics.sh --create --topic scheduler-task-3 --partitions 1 --replication-factor 1 --bootstrap-server kafka-1:9092

/opt/kafka/bin/kafka-topics.sh --create --topic ticket-updated-0 --partitions 1 --replication-factor 1 --bootstrap-server kafka-1:9092
/opt/kafka/bin/kafka-topics.sh --create --topic ticket-updated-1 --partitions 1 --replication-factor 1 --bootstrap-server kafka-1:9092
/opt/kafka/bin/kafka-topics.sh --create --topic ticket-updated-2 --partitions 1 --replication-factor 1 --bootstrap-server kafka-1:9092
/opt/kafka/bin/kafka-topics.sh --create --topic ticket-updated-3 --partitions 1 --replication-factor 1 --bootstrap-server kafka-1:9092
/opt/kafka/bin/kafka-topics.sh --create --topic ticket-updated-4 --partitions 1 --replication-factor 1 --bootstrap-server kafka-1:9092
/opt/kafka/bin/kafka-topics.sh --create --topic ticket-updated-5 --partitions 1 --replication-factor 1 --bootstrap-server kafka-1:9092
/opt/kafka/bin/kafka-topics.sh --create --topic ticket-updated-6 --partitions 1 --replication-factor 1 --bootstrap-server kafka-1:9092
/opt/kafka/bin/kafka-topics.sh --create --topic ticket-updated-7 --partitions 1 --replication-factor 1 --bootstrap-server kafka-1:9092
/opt/kafka/bin/kafka-topics.sh --create --topic ticket-updated-8 --partitions 1 --replication-factor 1 --bootstrap-server kafka-1:9092

/opt/kafka/bin/kafka-topics.sh --create --topic integration-sync-facebook-0 --partitions 1 --replication-factor 1 --bootstrap-server kafka-1:9092
/opt/kafka/bin/kafka-topics.sh --create --topic integration-sync-facebook-1 --partitions 1 --replication-factor 1 --bootstrap-server kafka-1:9092
/opt/kafka/bin/kafka-topics.sh --create --topic integration-sync-facebook-2 --partitions 1 --replication-factor 1 --bootstrap-server kafka-1:9092
/opt/kafka/bin/kafka-topics.sh --create --topic integration-sync-facebook-3 --partitions 1 --replication-factor 1 --bootstrap-server kafka-1:9092
/opt/kafka/bin/kafka-topics.sh --create --topic integration-sync-facebook-4 --partitions 1 --replication-factor 1 --bootstrap-server kafka-1:9092
/opt/kafka/bin/kafka-topics.sh --create --topic integration-sync-facebook-5 --partitions 1 --replication-factor 1 --bootstrap-server kafka-1:9092
/opt/kafka/bin/kafka-topics.sh --create --topic integration-sync-facebook-6 --partitions 1 --replication-factor 1 --bootstrap-server kafka-1:9092
/opt/kafka/bin/kafka-topics.sh --create --topic integration-sync-facebook-7 --partitions 1 --replication-factor 1 --bootstrap-server kafka-1:9092

/opt/kafka/bin/kafka-topics.sh --create --topic ticket-0 --partitions 4 --replication-factor 1 --bootstrap-server kafka-1:9092
/opt/kafka/bin/kafka-topics.sh --create --topic ticket-1 --partitions 4 --replication-factor 1 --bootstrap-server kafka-1:9092
/opt/kafka/bin/kafka-topics.sh --create --topic ticket-2 --partitions 4 --replication-factor 1 --bootstrap-server kafka-1:9092
/opt/kafka/bin/kafka-topics.sh --create --topic ticket-3 --partitions 4 --replication-factor 1 --bootstrap-server kafka-1:9092
/opt/kafka/bin/kafka-topics.sh --create --topic ticket-4 --partitions 4 --replication-factor 1 --bootstrap-server kafka-1:9092
/opt/kafka/bin/kafka-topics.sh --create --topic ticket-5 --partitions 4 --replication-factor 1 --bootstrap-server kafka-1:9092
/opt/kafka/bin/kafka-topics.sh --create --topic ticket-6 --partitions 4 --replication-factor 1 --bootstrap-server kafka-1:9092
/opt/kafka/bin/kafka-topics.sh --create --topic ticket-7 --partitions 4 --replication-factor 1 --bootstrap-server kafka-1:9092
/opt/kafka/bin/kafka-topics.sh --create --topic ticket-8 --partitions 4 --replication-factor 1 --bootstrap-server kafka-1:9092

/opt/kafka/bin/kafka-topics.sh --create --topic convo-event-0 --partitions 4 --replication-factor 1 --bootstrap-server kafka-1:9092
/opt/kafka/bin/kafka-topics.sh --create --topic convo-event-1 --partitions 4 --replication-factor 1 --bootstrap-server kafka-1:9092
/opt/kafka/bin/kafka-topics.sh --create --topic convo-event-2 --partitions 4 --replication-factor 1 --bootstrap-server kafka-1:9092
/opt/kafka/bin/kafka-topics.sh --create --topic convo-event-3 --partitions 4 --replication-factor 1 --bootstrap-server kafka-1:9092
/opt/kafka/bin/kafka-topics.sh --create --topic convo-event-4 --partitions 4 --replication-factor 1 --bootstrap-server kafka-1:9092
/opt/kafka/bin/kafka-topics.sh --create --topic convo-event-5 --partitions 4 --replication-factor 1 --bootstrap-server kafka-1:9092
/opt/kafka/bin/kafka-topics.sh --create --topic convo-event-6 --partitions 4 --replication-factor 1 --bootstrap-server kafka-1:9092
/opt/kafka/bin/kafka-topics.sh --create --topic convo-event-7 --partitions 4 --replication-factor 1 --bootstrap-server kafka-1:9092
/opt/kafka/bin/kafka-topics.sh --create --topic convo-event-8 --partitions 4 --replication-factor 1 --bootstrap-server kafka-1:9092

/opt/kafka/bin/kafka-topics.sh --create --topic send-convo-event-0 --partitions 10 --replication-factor 1 --bootstrap-server kafka-1:9092
/opt/kafka/bin/kafka-topics.sh --create --topic send-convo-event-1 --partitions 10 --replication-factor 1 --bootstrap-server kafka-1:9092
/opt/kafka/bin/kafka-topics.sh --create --topic send-convo-event-2 --partitions 10 --replication-factor 1 --bootstrap-server kafka-1:9092
/opt/kafka/bin/kafka-topics.sh --create --topic send-convo-event-3 --partitions 10 --replication-factor 1 --bootstrap-server kafka-1:9092
/opt/kafka/bin/kafka-topics.sh --create --topic send-convo-event-4 --partitions 10 --replication-factor 1 --bootstrap-server kafka-1:9092
/opt/kafka/bin/kafka-topics.sh --create --topic send-convo-event-5 --partitions 10 --replication-factor 1 --bootstrap-server kafka-1:9092
/opt/kafka/bin/kafka-topics.sh --create --topic send-convo-event-6 --partitions 10 --replication-factor 1 --bootstrap-server kafka-1:9092
/opt/kafka/bin/kafka-topics.sh --create --topic send-convo-event-7 --partitions 10 --replication-factor 1 --bootstrap-server kafka-1:9092
/opt/kafka/bin/kafka-topics.sh --create --topic send-convo-event-8 --partitions 10 --replication-factor 1 --bootstrap-server kafka-1:9092

/opt/kafka/bin/kafka-topics.sh --create --topic user-event-0 --partitions 4 --replication-factor 1 --bootstrap-server kafka-1:9092
/opt/kafka/bin/kafka-topics.sh --create --topic user-event-1 --partitions 4 --replication-factor 1 --bootstrap-server kafka-1:9092
/opt/kafka/bin/kafka-topics.sh --create --topic user-event-2 --partitions 4 --replication-factor 1 --bootstrap-server kafka-1:9092
/opt/kafka/bin/kafka-topics.sh --create --topic user-event-3 --partitions 4 --replication-factor 1 --bootstrap-server kafka-1:9092
/opt/kafka/bin/kafka-topics.sh --create --topic user-event-4 --partitions 4 --replication-factor 1 --bootstrap-server kafka-1:9092
/opt/kafka/bin/kafka-topics.sh --create --topic user-event-5 --partitions 4 --replication-factor 1 --bootstrap-server kafka-1:9092
/opt/kafka/bin/kafka-topics.sh --create --topic user-event-6 --partitions 4 --replication-factor 1 --bootstrap-server kafka-1:9092
/opt/kafka/bin/kafka-topics.sh --create --topic user-event-7 --partitions 4 --replication-factor 1 --bootstrap-server kafka-1:9092

/opt/kafka/bin/kafka-topics.sh --create --topic webhook-event-0 --partitions 4 --replication-factor 1 --bootstrap-server kafka-1:9092
/opt/kafka/bin/kafka-topics.sh --create --topic webhook-event-1 --partitions 4 --replication-factor 1 --bootstrap-server kafka-1:9092
/opt/kafka/bin/kafka-topics.sh --create --topic webhook-event-2 --partitions 4 --replication-factor 1 --bootstrap-server kafka-1:9092
/opt/kafka/bin/kafka-topics.sh --create --topic webhook-event-3 --partitions 4 --replication-factor 1 --bootstrap-server kafka-1:9092
/opt/kafka/bin/kafka-topics.sh --create --topic webhook-event-4 --partitions 4 --replication-factor 1 --bootstrap-server kafka-1:9092
/opt/kafka/bin/kafka-topics.sh --create --topic webhook-event-5 --partitions 4 --replication-factor 1 --bootstrap-server kafka-1:9092
/opt/kafka/bin/kafka-topics.sh --create --topic webhook-event-6 --partitions 4 --replication-factor 1 --bootstrap-server kafka-1:9092
/opt/kafka/bin/kafka-topics.sh --create --topic webhook-event-7 --partitions 4 --replication-factor 1 --bootstrap-server kafka-1:9092
/opt/kafka/bin/kafka-topics.sh --create --topic webhook-event-8 --partitions 4 --replication-factor 1 --bootstrap-server kafka-1:9092

/opt/kafka/bin/kafka-configs.sh --describe --topic webhook-event-7 --all --bootstrap-server kafka-1:9092
/opt/bitnami/kafka/bin/kafka-configs.sh --describe --topic search-index-1 --all --bootstrap-server kafkaatm:9094

/opt/kafka/bin/kafka-topics.sh --create --topic facebook-0 --partitions 4 --replication-factor 1 --bootstrap-server kafka-1:9092
/opt/kafka/bin/kafka-topics.sh --create --topic facebook-1 --partitions 4 --replication-factor 1 --bootstrap-server kafka-1:9092
/opt/kafka/bin/kafka-topics.sh --create --topic facebook-2 --partitions 4 --replication-factor 1 --bootstrap-server kafka-1:9092
/opt/kafka/bin/kafka-topics.sh --create --topic facebook-3 --partitions 4 --replication-factor 1 --bootstrap-server kafka-1:9092

# kafkamain
/opt/bitnami/kafka/bin/kafka-topics.sh --create --topic tiktok-0 --partitions 4 --replication-factor 1 --bootstrap-server kafkaatm:9094
/opt/bitnami/kafka/bin/kafka-topics.sh --create --topic tiktok-1 --partitions 4 --replication-factor 1 --bootstrap-server kafkaatm:9094
/opt/bitnami/kafka/bin/kafka-topics.sh --create --topic tiktok-2 --partitions 4 --replication-factor 1 --bootstrap-server kafkaatm:9094
/opt/bitnami/kafka/bin/kafka-topics.sh --create --topic tiktok-3 --partitions 4 --replication-factor 1 --bootstrap-server kafkaatm:9094

# kafkamain
/opt/bitnami/kafka/bin/kafka-topics.sh --create --topic whatsapp-0 --partitions 4 --replication-factor 1 --bootstrap-server kafkaatm:9094
/opt/bitnami/kafka/bin/kafka-topics.sh --create --topic whatsapp-1 --partitions 4 --replication-factor 1 --bootstrap-server kafkaatm:9094
/opt/bitnami/kafka/bin/kafka-topics.sh --create --topic whatsapp-2 --partitions 4 --replication-factor 1 --bootstrap-server kafkaatm:9094
/opt/bitnami/kafka/bin/kafka-topics.sh --create --topic whatsapp-3 --partitions 4 --replication-factor 1 --bootstrap-server kafkaatm:9094

/opt/kafka/bin/kafka-topics.sh --create --topic metric-count-log-0 --partitions 4 --replication-factor 1 --bootstrap-server kafka-1:9092
/opt/kafka/bin/kafka-topics.sh --create --topic metric-count-log-1 --partitions 4 --replication-factor 1 --bootstrap-server kafka-1:9092
/opt/kafka/bin/kafka-topics.sh --create --topic metric-count-log-2 --partitions 4 --replication-factor 1 --bootstrap-server kafka-1:9092
/opt/kafka/bin/kafka-topics.sh --create --topic metric-count-log-3 --partitions 4 --replication-factor 1 --bootstrap-server kafka-1:9092

/opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 --list

/opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 --describe --group search-1

/opt/kafka/bin/kafka-topics.sh --describe --topic send-convo-event-0 --bootstrap-server localhost:9092

/opt/kafka/bin/kafka-topics.sh --create --topic noti5-event-0 --partitions 4 --replication-factor 1 --bootstrap-server kafka-1:9092
/opt/kafka/bin/kafka-topics.sh --create --topic noti5-event-1 --partitions 4 --replication-factor 1 --bootstrap-server kafka-1:9092

/opt/kafka/bin/kafka-topics.sh --create --topic zalo-0 --partitions 4 --replication-factor 1 --bootstrap-server kafka-1:9092
/opt/kafka/bin/kafka-topics.sh --create --topic zalo-1 --partitions 4 --replication-factor 1 --bootstrap-server kafka-1:9092
/opt/kafka/bin/kafka-topics.sh --create --topic zalo-2 --partitions 4 --replication-factor 1 --bootstrap-server kafka-1:9092
/opt/kafka/bin/kafka-topics.sh --create --topic zalo-3 --partitions 4 --replication-factor 1 --bootstrap-server kafka-1:9092

/opt/kafka/bin/kafka-topics.sh --create --topic zaloperson-0 --partitions 4 --replication-factor 1 --bootstrap-server kafka-1:9092
/opt/kafka/bin/kafka-topics.sh --create --topic zaloperson-1 --partitions 4 --replication-factor 1 --bootstrap-server kafka-1:9092
/opt/kafka/bin/kafka-topics.sh --create --topic zaloperson-2 --partitions 4 --replication-factor 1 --bootstrap-server kafka-1:9092
/opt/kafka/bin/kafka-topics.sh --create --topic zaloperson-3 --partitions 4 --replication-factor 1 --bootstrap-server kafka-1:9092

/opt/kafka/bin/kafka-topics.sh --create --topic workflow-event-0 --partitions 8 --replication-factor 1 --bootstrap-server kafka-1:9092
/opt/kafka/bin/kafka-topics.sh --create --topic workflow-event-1 --partitions 8 --replication-factor 1 --bootstrap-server kafka-1:9092
/opt/kafka/bin/kafka-topics.sh --create --topic workflow-event-2 --partitions 8 --replication-factor 1 --bootstrap-server kafka-1:9092
/opt/kafka/bin/kafka-topics.sh --create --topic workflow-event-3 --partitions 8 --replication-factor 1 --bootstrap-server kafka-1:9092
/opt/kafka/bin/kafka-topics.sh --create --topic workflow-event-4 --partitions 8 --replication-factor 1 --bootstrap-server kafka-1:9092
/opt/kafka/bin/kafka-topics.sh --create --topic workflow-event-5 --partitions 8 --replication-factor 1 --bootstrap-server kafka-1:9092
/opt/kafka/bin/kafka-topics.sh --create --topic workflow-event-6 --partitions 8 --replication-factor 1 --bootstrap-server kafka-1:9092
/opt/kafka/bin/kafka-topics.sh --create --topic workflow-event-7 --partitions 8 --replication-factor 1 --bootstrap-server kafka-1:9092

/opt/kafka/bin/kafka-topics.sh --create --topic integration-updated --partitions 8 --replication-factor 1 --bootstrap-server kafka-1:9092

/opt/kafka/bin/kafka-topics.sh --create --topic counter --partitions 4 --replication-factor 1 --bootstrap-server kafka-1:9092

# /opt/kafka/bin/kafka-topics.sh --delete --topic counter --bootstrap-server kafka-1:9092

/opt/kafka/bin/kafka-topics.sh --create --topic counter-0 --partitions 4 --replication-factor 1 --bootstrap-server kafka-1:9092
/opt/kafka/bin/kafka-topics.sh --create --topic counter-1 --partitions 4 --replication-factor 1 --bootstrap-server kafka-1:9092
/opt/kafka/bin/kafka-topics.sh --create --topic counter-2 --partitions 4 --replication-factor 1 --bootstrap-server kafka-1:9092
/opt/kafka/bin/kafka-topics.sh --create --topic counter-3 --partitions 4 --replication-factor 1 --bootstrap-server kafkaatm:9094
/opt/kafka/bin/kafka-topics.sh --create --topic counter-4 --partitions 4 --replication-factor 1 --bootstrap-server kafkaatm:9094

/opt/bitnami/kafka/bin/kafka-topics.sh --create --topic tracking-events --partitions 1 --replication-factor 1 --bootstrap-server kafkaatm:9092
```

### Create topics in kafkaatm

```sh
/opt/kafka/bin/kafka-topics.sh --create --topic workflow-event-0 --partitions 8 --replication-factor 1 --bootstrap-server kafkaatm:9092
/opt/kafka/bin/kafka-topics.sh --create --topic workflow-event-1 --partitions 8 --replication-factor 1 --bootstrap-server kafkaatm:9092
/opt/kafka/bin/kafka-topics.sh --create --topic workflow-event-2 --partitions 8 --replication-factor 1 --bootstrap-server kafkaatm:9092
/opt/kafka/bin/kafka-topics.sh --create --topic workflow-event-3 --partitions 8 --replication-factor 1 --bootstrap-server kafkaatm:9092
/opt/kafka/bin/kafka-topics.sh --create --topic workflow-event-4 --partitions 8 --replication-factor 1 --bootstrap-server kafkaatm:9092
/opt/kafka/bin/kafka-topics.sh --create --topic workflow-event-5 --partitions 8 --replication-factor 1 --bootstrap-server kafkaatm:9092
/opt/kafka/bin/kafka-topics.sh --create --topic workflow-event-6 --partitions 8 --replication-factor 1 --bootstrap-server kafkaatm:9092
/opt/kafka/bin/kafka-topics.sh --create --topic workflow-event-7 --partitions 8 --replication-factor 1 --bootstrap-server kafkaatm:9092
/opt/kafka/bin/kafka-topics.sh --create --topic workflow-event-8 --partitions 8 --replication-factor 1 --bootstrap-server kafkaatm:9092
/opt/kafka/bin/kafka-topics.sh --list --bootstrap-server kafkaatm:9092
/opt/bitnami/kafka/bin/kafka-topics.sh --list --bootstrap-server kafkaatm:9094

/opt/bitnami/kafka/bin/kafka-configs.sh --bootstrap-server kafkaatm:9092 --entity-type topics --entity-name workflow-event-0 --alter --add-config retention.ms=86400000
/opt/bitnami/kafka/bin/kafka-configs.sh --bootstrap-server kafkaatm:9092 --entity-type topics --entity-name workflow-event-1 --alter --add-config retention.ms=86400000
/opt/bitnami/kafka/bin/kafka-configs.sh --bootstrap-server kafkaatm:9092 --entity-type topics --entity-name workflow-event-2 --alter --add-config retention.ms=86400000
/opt/bitnami/kafka/bin/kafka-configs.sh --bootstrap-server kafkaatm:9092 --entity-type topics --entity-name workflow-event-3 --alter --add-config retention.ms=86400000
/opt/bitnami/kafka/bin/kafka-configs.sh --bootstrap-server kafkaatm:9092 --entity-type topics --entity-name workflow-event-4 --alter --add-config retention.ms=86400000
/opt/bitnami/kafka/bin/kafka-configs.sh --bootstrap-server kafkaatm:9092 --entity-type topics --entity-name workflow-event-5 --alter --add-config retention.ms=86400000
/opt/bitnami/kafka/bin/kafka-configs.sh --bootstrap-server kafkaatm:9092 --entity-type topics --entity-name workflow-event-6 --alter --add-config retention.ms=86400000
/opt/bitnami/kafka/bin/kafka-configs.sh --bootstrap-server kafkaatm:9092 --entity-type topics --entity-name workflow-event-7 --alter --add-config retention.ms=86400000
/opt/bitnami/kafka/bin/kafka-configs.sh --bootstrap-server kafkaatm:9092 --entity-type topics --entity-name workflow-event-8 --alter --add-config retention.ms=86400000

/opt/bitnami/kafka/bin/kafka-topics.sh --create --topic workflow-action-0 --partitions 8 --replication-factor 1 --bootstrap-server kafkaatm:9092
/opt/bitnami/kafka/bin/kafka-topics.sh --create --topic workflow-action-1 --partitions 8 --replication-factor 1 --bootstrap-server kafkaatm:9092
/opt/bitnami/kafka/bin/kafka-topics.sh --create --topic workflow-action-2 --partitions 8 --replication-factor 1 --bootstrap-server kafkaatm:9092
/opt/bitnami/kafka/bin/kafka-topics.sh --create --topic workflow-action-3 --partitions 8 --replication-factor 1 --bootstrap-server kafkaatm:9092
/opt/bitnami/kafka/bin/kafka-topics.sh --create --topic workflow-action-4 --partitions 8 --replication-factor 1 --bootstrap-server kafkaatm:9092
/opt/bitnami/kafka/bin/kafka-topics.sh --create --topic workflow-action-5 --partitions 8 --replication-factor 1 --bootstrap-server kafkaatm:9092
/opt/bitnami/kafka/bin/kafka-topics.sh --create --topic workflow-action-6 --partitions 8 --replication-factor 1 --bootstrap-server kafkaatm:9092
/opt/bitnami/kafka/bin/kafka-topics.sh --create --topic workflow-action-7 --partitions 8 --replication-factor 1 --bootstrap-server kafkaatm:9092
/opt/bitnami/kafka/bin/kafka-topics.sh --create --topic workflow-action-8 --partitions 8 --replication-factor 1 --bootstrap-server kafkaatm:9092
/opt/bitnami/kafka/bin/kafka-topics.sh --list --bootstrap-server kafkaatm:9092

./kafka-consumer-groups.sh --bootstrap-server localhost:9092 --describe --group automation-8
./kafka-consumer-groups.sh --bootstrap-server localhost:9092 --describe --group automation-7
./kafka-consumer-groups.sh --bootstrap-server localhost:9092 --describe --group automation-6
./kafka-consumer-groups.sh --bootstrap-server localhost:9092 --describe --group automation-5
./kafka-consumer-groups.sh --bootstrap-server localhost:9092 --describe --group automation-4
./kafka-consumer-groups.sh --bootstrap-server localhost:9092 --describe --group automation-3
./kafka-consumer-groups.sh --bootstrap-server localhost:9092 --describe --group automation-2
./kafka-consumer-groups.sh --bootstrap-server localhost:9092 --describe --group automation-1
./kafka-consumer-groups.sh --bootstrap-server localhost:9092 --describe --group automation-0

/opt/bitnami/kafka/bin/kafka-topics.sh --create --topic counter-0 --partitions 4 --replication-factor 1 --bootstrap-server kafka-1:9092
/opt/bitnami/kafka/bin/kafka-topics.sh --create --topic counter-1 --partitions 4 --replication-factor 1 --bootstrap-server kafka-1:9092
/opt/bitnami/kafka/bin/kafka-topics.sh --create --topic counter-2 --partitions 4 --replication-factor 1 --bootstrap-server kafka-1:9092
/opt/bitnami/kafka/bin/kafka-topics.sh --create --topic counter-3 --partitions 4 --replication-factor 1 --bootstrap-server kafkaatm:9094
/opt/bitnami/kafka/bin/kafka-topics.sh --create --topic counter-4 --partitions 4 --replication-factor 1 --bootstrap-server kafkaatm:9094

/opt/bitnami/kafka/bin/kafka-topics.sh --create --topic interpoll --partitions 1 --replication-factor 1 --bootstrap-server kafkaatm:9094

/opt/bitnami/kafka/bin/kafka-topics.sh --list --bootstrap-server kafkaatm:9094

/opt/bitnami/kafka/bin/kafka-configs.sh --describe --topic counter-0 --all --bootstrap-server kafkaatm:9094

/opt/bitnami/kafka/bin/kafka-topics.sh --create --topic form-submit-0 --partitions 8 --replication-factor 1 --bootstrap-server kafkaatm:9092
/opt/bitnami/kafka/bin/kafka-topics.sh --create --topic form-submit-1 --partitions 8 --replication-factor 1 --bootstrap-server kafkaatm:9092
/opt/bitnami/kafka/bin/kafka-topics.sh --create --topic form-submit-2 --partitions 8 --replication-factor 1 --bootstrap-server kafkaatm:9092

/opt/bitnami/kafka/bin/kafka-configs.sh --bootstrap-server kafkaatm:9092 --entity-type topics --entity-name form-submit-0 --alter --add-config retention.ms=86400000
/opt/bitnami/kafka/bin/kafka-configs.sh --bootstrap-server kafkaatm:9092 --entity-type topics --entity-name form-submit-1 --alter --add-config retention.ms=86400000
/opt/bitnami/kafka/bin/kafka-configs.sh --bootstrap-server kafkaatm:9092 --entity-type topics --entity-name form-submit-2 --alter --add-config retention.ms=86400000

/opt/bitnami/kafka/bin/kafka-topics.sh --create --topic chatbot-event-0 --partitions 4 --replication-factor 1 --bootstrap-server kafkaatm:9092
/opt/bitnami/kafka/bin/kafka-topics.sh --create --topic chatbot-event-1 --partitions 4 --replication-factor 1 --bootstrap-server kafkaatm:9092
/opt/bitnami/kafka/bin/kafka-topics.sh --create --topic chatbot-event-2 --partitions 4 --replication-factor 1 --bootstrap-server kafkaatm:9092
/opt/bitnami/kafka/bin/kafka-topics.sh --create --topic chatbot-event-3 --partitions 4 --replication-factor 1 --bootstrap-server kafkaatm:9092
/opt/bitnami/kafka/bin/kafka-topics.sh --create --topic chatbot-event-4 --partitions 4 --replication-factor 1 --bootstrap-server kafkaatm:9092

# docker exec -it kafka /bin/sh
/opt/bitnami/kafka/bin/kafka-topics.sh --create --topic noti-inbox-0 --partitions 4 --replication-factor 1 --bootstrap-server kafkaatm:9092
/opt/bitnami/kafka/bin/kafka-topics.sh --create --topic noti-inbox-1 --partitions 4 --replication-factor 1 --bootstrap-server kafkaatm:9092
/opt/bitnami/kafka/bin/kafka-topics.sh --create --topic noti-inbox-2 --partitions 4 --replication-factor 1 --bootstrap-server kafkaatm:9092

/opt/bitnami/kafka/bin/kafka-topics.sh --list --bootstrap-server kafkaatm:9092
```
