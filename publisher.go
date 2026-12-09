package kafka

import (
	"errors"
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
	mu   sync.Mutex
	prod sarama.SyncProducer
}

// producers maps "<mode>|<broker>" -> *producerEntry
var producers sync.Map

// getProducer returns the shared sync producer for broker (one address or a
// comma-separated list). hashed producers pick the partition from the message
// key, the others use msg.Partition.
// It blocks (retrying) until the producer can be created.
func getProducer(broker string, hashed bool) sarama.SyncProducer {
	key := "manual|" + broker
	if hashed {
		key = "hash|" + broker
	}
	v, _ := producers.LoadOrStore(key, &producerEntry{})
	entry := v.(*producerEntry)

	entry.mu.Lock()
	defer entry.mu.Unlock()
	if entry.prod != nil {
		return entry.prod
	}

	config := newProducerConfig(hashed)
	for {
		producer, err := newSyncProducer(splitBrokers(broker), config)
		if err == nil {
			entry.prod = producer
			return producer
		}
		log.Err("subiz", err, "msg", "cannot create kafka sync producer, retry in 5 sec", "broker", broker)
		time.Sleep(producerRetryDelay)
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
// partition by hashing key when par is -1. It returns (-1, -1) on failure.
func PublishToPartition(broker, topic string, data interface{}, par int32, key string) (int32, int64) {
	value, err := encodeValue(data)
	if err != nil {
		log.Err("subiz", err, "msg", "invalid kafka message, not published", "topic", topic, "partition", par, "key", key)
		return -1, -1
	}

	prod := getProducer(broker, par == -1)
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
			return partition, offset
		}

		retriable := isRetriable(err)
		log.Err("subiz", err, "msg", "unable to publish kafka message", "topic", topic, "partition", par, "key", key, "size", len(value), "attempt", attempt, "retriable", retriable)
		if !retriable || attempt >= publishMaxAttempts {
			return -1, -1
		}
		time.Sleep(publishRetryBackoff)
	}
}
