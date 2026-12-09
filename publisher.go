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

// PublishOption changes how PublishContext and PublishToPartitionContext
// send a message.
type PublishOption func(*publishOptions)

type publishOptions struct {
	durable  bool
	attempts int // 0: the defaults, see MaxAttempts
}

// Durable waits until every in-sync replica has written the message
// (acks=all) and uses an idempotent producer, so a retry inside sarama cannot
// write the message twice. Use it for data that must not be lost, such as what
// customers submit. Each send then waits for the replication, and the producer
// keeps one request in flight per broker, so do not use it for high-volume
// topics that can afford to lose a message.
//
// Durable messages go through their own producer, separate from the default
// one of the same broker.
func Durable() PublishOption {
	return func(o *publishOptions) { o.durable = true }
}

// MaxAttempts limits how many times creating the producer and sending the
// message are tried before the error is returned; n below 1 counts as 1.
// MaxAttempts(1) fails fast: nothing is tried again at this level, which suits
// a request handler that answers 503 and lets its client retry. Sarama still
// retries a send internally (Producer.Retry.Max, 100ms apart), for example
// while a partition changes leader.
//
// Without it, a send is tried 10 times, 5 seconds apart, and creating the
// producer is retried every 5 seconds until ctx is done.
func MaxAttempts(n int) PublishOption {
	return func(o *publishOptions) { o.attempts = max(n, 1) }
}

type producerResult struct {
	prod sarama.SyncProducer
	err  error
}

// getProducer returns the shared sync producer for broker (one address or a
// comma-separated list). hashed producers pick the partition from the message
// key, the others use msg.Partition. durable producers use acks=all and are
// idempotent.
// It retries until the producer can be created, ctx is done, or attempts
// (when above 0) creations failed.
func getProducer(ctx context.Context, broker string, hashed, durable bool, attempts int) (sarama.SyncProducer, error) {
	key := "manual|" + broker
	if hashed {
		key = "hash|" + broker
	}
	if durable {
		key = "durable-" + key
	}
	v, ok := producers.Load(key)
	if !ok {
		v, _ = producers.LoadOrStore(key, &producerEntry{sem: make(chan struct{}, 1)})
	}
	entry := v.(*producerEntry)

	config := newProducerConfig(hashed, durable)
	for attempt := 1; ; attempt++ {
		select {
		case entry.sem <- struct{}{}:
		case <-ctx.Done():
			return nil, fmt.Errorf("kafka: waiting for the producer of %s: %w", broker, context.Cause(ctx))
		}
		if entry.prod != nil {
			prod := entry.prod
			<-entry.sem
			return prod, nil
		}

		// sarama does not take a context and can dial for a long time, so the
		// producer is created in the background: it keeps the lock until it
		// finishes and stores the producer for the next publisher, even when
		// this caller has given up.
		done := make(chan producerResult, 1)
		go func() {
			defer func() { <-entry.sem }()
			prod, err := newSyncProducer(splitBrokers(broker), config)
			if err == nil {
				entry.prod = prod
			}
			done <- producerResult{prod, err}
		}()

		var res producerResult
		select {
		case res = <-done:
		case <-ctx.Done():
			return nil, fmt.Errorf("kafka: creating the producer of %s: %w", broker, context.Cause(ctx))
		}
		if res.err == nil {
			return res.prod, nil
		}
		log.Err("subiz", res.err, "msg", "cannot create kafka sync producer", "broker", broker, "attempt", attempt)
		if attempts > 0 && attempt >= attempts {
			return nil, fmt.Errorf("kafka: cannot create producer for %s: giving up after %d attempts: %w", broker, attempt, res.err)
		}
		select {
		case <-ctx.Done():
			return nil, fmt.Errorf("kafka: cannot create producer for %s: %w", broker, errors.Join(context.Cause(ctx), res.err))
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
// Transient errors are retried up to 10 times, 5 seconds apart (see
// MaxAttempts). It returns an error when data is invalid, when the error
// cannot succeed on retry (e.g. a message larger than 10MB), when every
// attempt failed, or when ctx is done (which also stops waiting for a broker
// that is down).
//
// By default the message is acknowledged by the partition leader only; pass
// Durable for data that must survive the loss of the leader.
func PublishContext(ctx context.Context, broker, topic string, data any, key string, opts ...PublishOption) (partition int32, offset int64, err error) {
	if key == "" {
		key = strconv.Itoa(int(time.Now().UnixNano()))
	}
	return PublishToPartitionContext(ctx, broker, topic, data, -1, key, opts...)
}

// PublishToPartitionContext is like PublishContext but sends data to the given
// partition, or picks the partition by hashing key when par is -1.
func PublishToPartitionContext(ctx context.Context, broker, topic string, data any, par int32, key string, opts ...PublishOption) (partition int32, offset int64, err error) {
	var o publishOptions
	for _, opt := range opts {
		opt(&o)
	}
	maxAttempts := publishMaxAttempts
	if o.attempts > 0 {
		maxAttempts = o.attempts
	}

	value, err := encodeValue(data)
	if err != nil {
		return -1, -1, err
	}

	prod, err := getProducer(ctx, broker, par == -1, o.durable, o.attempts)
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
		if attempt >= maxAttempts {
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
