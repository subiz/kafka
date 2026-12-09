package kafka

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"sync"
	"time"

	"github.com/IBM/sarama"
	"github.com/subiz/log"
	"google.golang.org/protobuf/proto"
)

const publishMaxAttempts = 10

// variables so tests can shorten the delays and fake the producer
var (
	publishRetryBackoff = 5 * time.Second
	producerRetryDelay  = 5 * time.Second
	newSyncProducer     = sarama.NewSyncProducer
)

// producerEntry holds one lazily-created producer. Each entry has its own
// lock, so a broker that is down only blocks publishers of that broker.
type producerEntry struct {
	sem  chan struct{}       // 1-slot lock, can be given up when the context is done
	prod sarama.SyncProducer // guarded by sem
}

// producers maps "<mode>|<broker>" -> *producerEntry
var producers sync.Map

// getProducer returns the shared sync producer for broker (one address or a
// comma-separated list). hashed producers pick the partition from the message
// key, the others use msg.Partition.
// It retries until the producer can be created or ctx is done.
func getProducer(ctx context.Context, broker string, hashed bool) (sarama.SyncProducer, error) {
	key := "manual|" + broker
	if hashed {
		key = "hash|" + broker
	}
	v, ok := producers.Load(key)
	if !ok {
		v, _ = producers.LoadOrStore(key, &producerEntry{sem: make(chan struct{}, 1)})
	}
	entry := v.(*producerEntry)

	select {
	case entry.sem <- struct{}{}:
	case <-ctx.Done():
		return nil, fmt.Errorf("kafka: waiting for the producer of %s: %w", broker, context.Cause(ctx))
	}
	defer func() { <-entry.sem }()
	if entry.prod != nil {
		return entry.prod, nil
	}

	config := newProducerConfig(hashed)
	for {
		producer, err := newSyncProducer(splitBrokers(broker), config)
		if err == nil {
			entry.prod = producer
			return producer, nil
		}
		log.Err("subiz", err, "msg", "cannot create kafka sync producer, retry in 5 sec", "broker", broker)
		select {
		case <-ctx.Done():
			return nil, fmt.Errorf("kafka: cannot create producer for %s: %w", broker, errors.Join(context.Cause(ctx), err))
		case <-time.After(producerRetryDelay):
		}
	}
}

// encodeValue converts data to the raw message value.
func encodeValue(data any) ([]byte, error) {
	switch data := data.(type) {
	case nil:
		return nil, errors.New("kafka: value is nil")
	case proto.Message:
		return proto.Marshal(data)
	case []byte:
		return data, nil
	case string:
		return []byte(data), nil
	default:
		return nil, errors.New("kafka: value should be type of proto.Message, []byte or string")
	}
}

// isRetriable tells whether sending the same message again may succeed.
func isRetriable(err error) bool {
	var cfgErr sarama.ConfigurationError
	if errors.As(err, &cfgErr) { // e.g. message larger than Producer.MaxMessageBytes
		return false
	}
	var encErr sarama.PacketEncodingError
	if errors.As(err, &encErr) {
		return false
	}
	if errors.Is(err, sarama.ErrInvalidPartition) ||
		errors.Is(err, sarama.ErrMessageSizeTooLarge) ||
		errors.Is(err, sarama.ErrInvalidMessage) ||
		errors.Is(err, sarama.ErrInvalidTopic) {
		return false
	}
	return true
}

// PublishContext sends data (a proto.Message, []byte or string) to topic. The
// partition is chosen by hashing key; an empty key picks a random partition.
//
// Transient errors are retried up to 10 times, 5 seconds apart. It returns
// an error when data is invalid, when the error cannot succeed on retry
// (e.g. a message larger than 10MB), when every attempt failed, or when ctx
// is done (which also stops waiting for a broker that is down).
func PublishContext(ctx context.Context, broker, topic string, data any, key string) (partition int32, offset int64, err error) {
	if key == "" {
		key = strconv.Itoa(int(time.Now().UnixNano()))
	}
	return PublishToPartitionContext(ctx, broker, topic, data, -1, key)
}

// PublishToPartitionContext is like PublishContext but sends data to the given
// partition, or picks the partition by hashing key when par is -1.
func PublishToPartitionContext(ctx context.Context, broker, topic string, data any, par int32, key string) (partition int32, offset int64, err error) {
	value, err := encodeValue(data)
	if err != nil {
		return -1, -1, err
	}

	prod, err := getProducer(ctx, broker, par == -1)
	if err != nil {
		return -1, -1, err
	}
	for attempt := 1; ; attempt++ {
		// use a fresh message for each attempt, sarama keeps internal state in it
		msg := &sarama.ProducerMessage{
			Topic:     topic,
			Partition: par,
			Key:       sarama.StringEncoder(key),
			Value:     sarama.ByteEncoder(value),
		}
		partition, offset, err := prod.SendMessage(msg)
		if err == nil {
			return partition, offset, nil
		}

		retriable := isRetriable(err)
		log.Err("subiz", err, "msg", "unable to publish kafka message", "topic", topic, "partition", par, "key", key, "size", len(value), "attempt", attempt, "retriable", retriable)
		if !retriable {
			return -1, -1, fmt.Errorf("kafka: publish to %s: %w", topic, err)
		}
		if attempt >= publishMaxAttempts {
			return -1, -1, fmt.Errorf("kafka: publish to %s: giving up after %d attempts: %w", topic, attempt, err)
		}
		select {
		case <-ctx.Done():
			return -1, -1, fmt.Errorf("kafka: publish to %s: %w", topic, errors.Join(context.Cause(ctx), err))
		case <-time.After(publishRetryBackoff):
		}
	}
}

// Publish sends data to topic, see PublishContext. It returns (-1, -1) on
// failure and blocks while the broker is unreachable.
//
// Deprecated: use PublishContext, which reports the error.
func Publish(broker string, topic string, data interface{}, keys ...string) (int32, int64) {
	var key string
	if len(keys) > 0 {
		key = keys[0]
	} else {
		// random
		key = strconv.Itoa(int(time.Now().UnixNano()))
	}
	return PublishToPartition(broker, topic, data, -1, key)
}

// PublishToPartition sends data to the given partition of topic, or picks the
// partition by hashing key when par is -1. It returns (-1, -1) on failure and
// blocks while the broker is unreachable.
//
// Deprecated: use PublishToPartitionContext, which reports the error.
func PublishToPartition(broker, topic string, data interface{}, par int32, key string) (int32, int64) {
	partition, offset, err := PublishToPartitionContext(context.Background(), broker, topic, data, par, key)
	if err != nil {
		log.Err("subiz", err, "msg", "kafka message not published", "topic", topic, "partition", par, "key", key)
	}
	return partition, offset
}
