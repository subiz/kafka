package kafka

import (
	"context"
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

func TestPublishContextReturnsErrors(t *testing.T) {
	ctx := context.Background()

	prod := &fakeProducer{send: func(int32, *sarama.ProducerMessage) (int32, int64, error) {
		return -1, -1, sarama.ConfigurationError("Attempt to produce message larger than configured Producer.MaxMessageBytes")
	}}
	broker := useFakeProducer(t, prod, nil)

	if _, _, err := PublishContext(ctx, broker, "topic", nil, "k"); err == nil {
		t.Fatal("expect an error for a nil value")
	}

	_, _, err := PublishContext(ctx, broker, "topic", "x", "k")
	var cfgErr sarama.ConfigurationError
	if !errors.As(err, &cfgErr) {
		t.Fatalf("expect the sarama ConfigurationError, got %v", err)
	}

	prod.send = func(int32, *sarama.ProducerMessage) (int32, int64, error) { return -1, -1, sarama.ErrOutOfBrokers }
	if _, _, err = PublishToPartitionContext(ctx, broker, "topic", "x", 2, "k"); !errors.Is(err, sarama.ErrOutOfBrokers) {
		t.Fatalf("expect ErrOutOfBrokers after the last attempt, got %v", err)
	}

	prod.send = func(_ int32, msg *sarama.ProducerMessage) (int32, int64, error) { return msg.Partition, 9, nil }
	par, offset, err := PublishToPartitionContext(ctx, broker, "topic", "x", 2, "k")
	if err != nil || par != 2 || offset != 9 {
		t.Fatalf("expect success, got %d %d %v", par, offset, err)
	}
}

func TestPublishContextCancelStopsRetrying(t *testing.T) {
	prod := &fakeProducer{send: func(int32, *sarama.ProducerMessage) (int32, int64, error) {
		return -1, -1, sarama.ErrNotLeaderForPartition
	}}
	broker := useFakeProducer(t, prod, nil)
	publishRetryBackoff = time.Hour

	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	start := time.Now()
	_, _, err := PublishContext(ctx, broker, "topic", "x", "k")
	if time.Since(start) > 2*time.Second {
		t.Fatalf("cancel must stop the retries, took %s", time.Since(start))
	}
	if !errors.Is(err, context.DeadlineExceeded) || !errors.Is(err, sarama.ErrNotLeaderForPartition) {
		t.Fatalf("expect deadline and the last send error, got %v", err)
	}
}

func TestPublishContextBrokerDown(t *testing.T) {
	oldNew, oldDelay := newSyncProducer, producerRetryDelay
	created := &atomic.Int32{}
	newSyncProducer = func([]string, *sarama.Config) (sarama.SyncProducer, error) {
		created.Add(1)
		return nil, sarama.ErrOutOfBrokers
	}
	producerRetryDelay = time.Hour
	t.Cleanup(func() { newSyncProducer, producerRetryDelay = oldNew, oldDelay })
	broker := fmt.Sprintf("down-%d:9092", fakeBrokerSeq.Add(1))

	// the first caller keeps retrying to create the producer
	first := make(chan error, 1)
	ctx1, cancel1 := context.WithTimeout(context.Background(), 300*time.Millisecond)
	defer cancel1()
	go func() {
		_, _, err := PublishContext(ctx1, broker, "topic", "x", "k")
		first <- err
	}()
	waitFor(t, "first producer attempt", func() bool { return created.Load() == 1 })

	// a second caller must also give up on its own deadline
	ctx2, cancel2 := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel2()
	start := time.Now()
	_, _, err := PublishContext(ctx2, broker, "topic", "x", "k")
	if !errors.Is(err, context.DeadlineExceeded) || time.Since(start) > 200*time.Millisecond {
		t.Fatalf("second caller: expect deadline exceeded quickly, got %v after %s", err, time.Since(start))
	}

	if err := <-first; !errors.Is(err, context.DeadlineExceeded) || !errors.Is(err, sarama.ErrOutOfBrokers) {
		t.Fatalf("first caller: expect deadline and the connection error, got %v", err)
	}
}

func TestDurableProducerConfig(t *testing.T) {
	for _, hashed := range []bool{true, false} {
		c := newProducerConfig(hashed, true)
		if err := c.Validate(); err != nil {
			t.Fatalf("hashed=%v: durable config is invalid: %v", hashed, err)
		}
		if c.Producer.RequiredAcks != sarama.WaitForAll || !c.Producer.Idempotent {
			t.Fatalf("hashed=%v: expect acks=all and idempotent, got acks=%d idempotent=%v", hashed, c.Producer.RequiredAcks, c.Producer.Idempotent)
		}
		c = newProducerConfig(hashed, false)
		if err := c.Validate(); err != nil {
			t.Fatalf("hashed=%v: default config is invalid: %v", hashed, err)
		}
		if c.Producer.RequiredAcks != sarama.WaitForLocal || c.Producer.Idempotent {
			t.Fatalf("hashed=%v: the default must stay acks=1, got acks=%d idempotent=%v", hashed, c.Producer.RequiredAcks, c.Producer.Idempotent)
		}
	}
}

func TestPublishDurableUsesOwnProducer(t *testing.T) {
	prod := &fakeProducer{send: func(int32, *sarama.ProducerMessage) (int32, int64, error) { return 0, 1, nil }}
	broker := useFakeProducer(t, prod, nil)
	var mu sync.Mutex
	var configs []*sarama.Config
	newSyncProducer = func(_ []string, c *sarama.Config) (sarama.SyncProducer, error) {
		mu.Lock()
		defer mu.Unlock()
		configs = append(configs, c)
		return prod, nil
	}

	ctx := context.Background()
	for range 2 {
		if _, _, err := PublishContext(ctx, broker, "topic", "x", "k"); err != nil {
			t.Fatal(err)
		}
		if _, _, err := PublishContext(ctx, broker, "topic", "x", "k", Durable()); err != nil {
			t.Fatal(err)
		}
	}
	if len(configs) != 2 {
		t.Fatalf("expect one default and one durable producer, got %d producers", len(configs))
	}
	if configs[0].Producer.Idempotent || !configs[1].Producer.Idempotent || configs[1].Producer.RequiredAcks != sarama.WaitForAll {
		t.Fatalf("expect the second producer to be the durable one")
	}
}

func TestPublishMaxAttemptsFailsFast(t *testing.T) {
	prod := &fakeProducer{send: func(int32, *sarama.ProducerMessage) (int32, int64, error) {
		return -1, -1, sarama.ErrNotLeaderForPartition
	}}
	broker := useFakeProducer(t, prod, nil)
	publishRetryBackoff = time.Hour

	start := time.Now()
	_, _, err := PublishContext(context.Background(), broker, "topic", "x", "k", MaxAttempts(1))
	if !errors.Is(err, sarama.ErrNotLeaderForPartition) || time.Since(start) > 2*time.Second {
		t.Fatalf("expect the send error at once, got %v after %s", err, time.Since(start))
	}
	if n := prod.calls.Load(); n != 1 {
		t.Fatalf("expect 1 attempt, got %d", n)
	}

	prod.calls.Store(0)
	publishRetryBackoff = time.Millisecond
	if _, _, err := PublishContext(context.Background(), broker, "topic", "x", "k", MaxAttempts(3)); err == nil {
		t.Fatal("expect failure")
	}
	if n := prod.calls.Load(); n != 3 {
		t.Fatalf("expect 3 attempts, got %d", n)
	}
}

func TestPublishMaxAttemptsProducerCreation(t *testing.T) {
	oldNew, oldDelay := newSyncProducer, producerRetryDelay
	created := &atomic.Int32{}
	newSyncProducer = func([]string, *sarama.Config) (sarama.SyncProducer, error) {
		created.Add(1)
		return nil, sarama.ErrOutOfBrokers
	}
	producerRetryDelay = time.Hour
	t.Cleanup(func() { newSyncProducer, producerRetryDelay = oldNew, oldDelay })
	broker := fmt.Sprintf("down-%d:9092", fakeBrokerSeq.Add(1))

	start := time.Now()
	_, _, err := PublishContext(context.Background(), broker, "topic", "x", "k", Durable(), MaxAttempts(1))
	if !errors.Is(err, sarama.ErrOutOfBrokers) || time.Since(start) > 2*time.Second {
		t.Fatalf("expect the connection error at once, got %v after %s", err, time.Since(start))
	}
	if n := created.Load(); n != 1 {
		t.Fatalf("expect 1 creation attempt, got %d", n)
	}
}

// sarama ignores the context while it dials: the caller must not wait for it,
// and the producer it eventually creates must be kept for the next publisher.
func TestPublishContextSlowProducerCreation(t *testing.T) {
	prod := &fakeProducer{send: func(int32, *sarama.ProducerMessage) (int32, int64, error) { return 0, 5, nil }}
	broker := useFakeProducer(t, prod, nil)
	release := make(chan struct{})
	created := &atomic.Int32{}
	newSyncProducer = func([]string, *sarama.Config) (sarama.SyncProducer, error) {
		created.Add(1)
		<-release
		return prod, nil
	}

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	start := time.Now()
	_, _, err := PublishContext(ctx, broker, "topic", "x", "k", MaxAttempts(1))
	if !errors.Is(err, context.DeadlineExceeded) || time.Since(start) > 200*time.Millisecond {
		t.Fatalf("expect deadline exceeded quickly, got %v after %s", err, time.Since(start))
	}

	close(release)
	if _, offset, err := PublishContext(context.Background(), broker, "topic", "x", "k"); err != nil || offset != 5 {
		t.Fatalf("expect success, got offset=%d err=%v", offset, err)
	}
	if n := created.Load(); n != 1 {
		t.Fatalf("expect the slow producer to be reused, got %d creations", n)
	}
}

// needs the local Kafka of consumer_test.go
func TestPublishDurableRealBroker(t *testing.T) {
	topic := SetupConsumerTest()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	for i := range 3 {
		_, offset, err := PublishContext(ctx, testbroker, topic, fmt.Sprintf("msg-%d", i), "k", Durable(), MaxAttempts(1))
		if err != nil {
			t.Fatal(err)
		}
		if offset != int64(i) {
			t.Fatalf("expect offset %d, got %d", i, offset)
		}
	}
}
