package kafka

import (
	"strings"
	"time"

	"github.com/IBM/sarama"
)

// KafkaVersion is the protocol version used by every client this package
// creates. Override it once at startup (before the first Consume or Publish)
// when talking to a cluster older than this version.
var KafkaVersion = sarama.V3_3_1_0

// splitBrokers accepts a single address or a comma-separated list of
// addresses, e.g. "kafka-1:9092,kafka-2:9092".
func splitBrokers(broker string) []string {
	var brokers []string
	for _, b := range strings.Split(broker, ",") {
		if b = strings.TrimSpace(b); b != "" {
			brokers = append(brokers, b)
		}
	}
	return brokers
}

func newConsumerConfig() *sarama.Config {
	config := sarama.NewConfig()
	config.Version = KafkaVersion
	config.Consumer.Group.Rebalance.GroupStrategies = []sarama.BalanceStrategy{sarama.NewBalanceStrategyRoundRobin()}
	config.Consumer.Offsets.Initial = sarama.OffsetOldest
	config.Admin.Timeout = 10 * time.Second
	return config
}

// newProducerConfig returns the config for a sync producer. hashed producers
// pick the partition from the message key, the others use msg.Partition.
// durable producers wait for every in-sync replica (acks=all) and are
// idempotent, so sarama's internal retries cannot write a message twice.
func newProducerConfig(hashed, durable bool) *sarama.Config {
	config := sarama.NewConfig()
	config.Version = KafkaVersion
	config.Producer.Return.Successes = true
	config.Producer.Return.Errors = true
	config.Producer.MaxMessageBytes = 10 * 1024 * 1024
	config.Producer.Retry.Max = 10
	if hashed {
		config.Producer.Partitioner = sarama.NewHashPartitioner
	} else {
		config.Producer.Partitioner = sarama.NewManualPartitioner
	}
	if durable {
		config.Producer.RequiredAcks = sarama.WaitForAll
		config.Producer.Idempotent = true
		// required by the idempotent producer: retries keep the message order
		config.Net.MaxOpenRequests = 1
	}
	return config
}
