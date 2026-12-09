package kafka

import (
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/IBM/sarama"
)

// fakeProducer implements only SendMessage, the rest of sarama.SyncProducer
// is left to the embedded nil interface (never called by this package).
type fakeProducer struct {
	sarama.SyncProducer
	calls atomic.Int32
	send  func(attempt int32, msg *sarama.ProducerMessage) (int32, int64, error)
}

func (f *fakeProducer) SendMessage(msg *sarama.ProducerMessage) (int32, int64, error) {
	return f.send(f.calls.Add(1), msg)
}

var fakeBrokerSeq atomic.Int32

// useFakeProducer makes every new producer the given fake and returns a broker
// address that has never been used, so no cached producer is reused.
func useFakeProducer(t *testing.T, prod *fakeProducer, created *atomic.Int32) string {
	oldNew, oldBackoff := newSyncProducer, publishRetryBackoff
	newSyncProducer = func(addrs []string, _ *sarama.Config) (sarama.SyncProducer, error) {
		if created != nil {
			created.Add(1)
		}
		time.Sleep(10 * time.Millisecond) // widen the window for concurrent callers
		return prod, nil
	}
	publishRetryBackoff = time.Millisecond
	t.Cleanup(func() { newSyncProducer, publishRetryBackoff = oldNew, oldBackoff })
	return fmt.Sprintf("fake-%d:9092", fakeBrokerSeq.Add(1))
}

func TestPublishSuccess(t *testing.T) {
	var gotKey, gotValue string
	prod := &fakeProducer{send: func(_ int32, msg *sarama.ProducerMessage) (int32, int64, error) {
		k, _ := msg.Key.Encode()
		v, _ := msg.Value.Encode()
		gotKey, gotValue = string(k), string(v)
		return msg.Partition, 42, nil
	}}
	broker := useFakeProducer(t, prod, nil)

	par, offset := PublishToPartition(broker, "topic", "hello", 3, "k1")
	if par != 3 || offset != 42 || gotKey != "k1" || gotValue != "hello" {
		t.Fatalf("got par=%d offset=%d key=%q value=%q", par, offset, gotKey, gotValue)
	}
}

func TestPublishRetriesTransientError(t *testing.T) {
	prod := &fakeProducer{send: func(attempt int32, msg *sarama.ProducerMessage) (int32, int64, error) {
		if attempt < 3 {
			return -1, -1, sarama.ErrNotLeaderForPartition
		}
		return 1, 7, nil
	}}
	broker := useFakeProducer(t, prod, nil)

	if par, offset := Publish(broker, "topic", []byte("x"), "k"); par != 1 || offset != 7 {
		t.Fatalf("expect success after retries, got %d %d", par, offset)
	}
	if n := prod.calls.Load(); n != 3 {
		t.Fatalf("expect 3 attempts, got %d", n)
	}
}

func TestPublishGivesUpAfterMaxAttempts(t *testing.T) {
	prod := &fakeProducer{send: func(int32, *sarama.ProducerMessage) (int32, int64, error) {
		return -1, -1, sarama.ErrOutOfBrokers
	}}
	broker := useFakeProducer(t, prod, nil)

	if par, offset := Publish(broker, "topic", "x"); par != -1 || offset != -1 {
		t.Fatalf("expect failure, got %d %d", par, offset)
	}
	if n := prod.calls.Load(); n != publishMaxAttempts {
		t.Fatalf("expect %d attempts, got %d", publishMaxAttempts, n)
	}
}

func TestPublishDoesNotRetryNonRetriableError(t *testing.T) {
	prod := &fakeProducer{send: func(int32, *sarama.ProducerMessage) (int32, int64, error) {
		// what sarama returns for a message larger than Producer.MaxMessageBytes
		return -1, -1, sarama.ConfigurationError("Attempt to produce message larger than configured Producer.MaxMessageBytes")
	}}
	broker := useFakeProducer(t, prod, nil)

	if par, _ := PublishToPartition(broker, "topic", "x", 0, "k"); par != -1 {
		t.Fatalf("expect failure, got partition %d", par)
	}
	if n := prod.calls.Load(); n != 1 {
		t.Fatalf("non-retriable error must be sent once, got %d attempts", n)
	}
}

func TestPublishConcurrentSharesProducer(t *testing.T) {
	prod := &fakeProducer{send: func(int32, *sarama.ProducerMessage) (int32, int64, error) { return 0, 0, nil }}
	created := &atomic.Int32{}
	broker := useFakeProducer(t, prod, created)

	wg := sync.WaitGroup{}
	for range 50 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			Publish(broker, "topic", "x")
		}()
	}
	wg.Wait()
	if n := created.Load(); n != 1 {
		t.Fatalf("expect exactly 1 producer created, got %d", n)
	}
}

func TestPublishInvalidValue(t *testing.T) {
	prod := &fakeProducer{send: func(int32, *sarama.ProducerMessage) (int32, int64, error) { return 0, 0, nil }}
	broker := useFakeProducer(t, prod, nil)

	if par, _ := PublishToPartition(broker, "t", nil, 0, "k"); par != -1 {
		t.Fatal("nil value must not be published")
	}
	if par, _ := PublishToPartition(broker, "t", 123, 0, "k"); par != -1 {
		t.Fatal("int value must not be published")
	}
	if n := prod.calls.Load(); n != 0 {
		t.Fatalf("invalid values must not reach the producer, got %d calls", n)
	}
}

func TestSplitBrokers(t *testing.T) {
	got := splitBrokers(" kafka-1:9092, kafka-2:9092,,")
	if len(got) != 2 || got[0] != "kafka-1:9092" || got[1] != "kafka-2:9092" {
		t.Fatalf("got %v", got)
	}
}

func TestIsRetriable(t *testing.T) {
	cases := []struct {
		err  error
		want bool
	}{
		{sarama.ConfigurationError("too large"), false},
		{sarama.PacketEncodingError{Info: "bad"}, false},
		{sarama.ErrInvalidPartition, false},
		{sarama.ErrMessageSizeTooLarge, false},
		{sarama.ErrNotLeaderForPartition, true},
		{sarama.ErrOutOfBrokers, true},
		{errors.New("i/o timeout"), true},
	}
	for _, c := range cases {
		if got := isRetriable(c.err); got != c.want {
			t.Errorf("isRetriable(%v) = %v, want %v", c.err, got, c.want)
		}
	}
}
