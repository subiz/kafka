package kafka

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/IBM/sarama"
)

// fakeSession records the offsets marked per partition
type fakeSession struct {
	sarama.ConsumerGroupSession // methods not overridden are never called
	ctx                         context.Context
	mu                          sync.Mutex
	marked                      map[int32]int64
}

func newFakeSession() *fakeSession {
	return &fakeSession{ctx: context.Background(), marked: map[int32]int64{}}
}

func (s *fakeSession) Context() context.Context { return s.ctx }

func (s *fakeSession) MarkOffset(topic string, partition int32, offset int64, metadata string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if offset > s.marked[partition] {
		s.marked[partition] = offset
	}
}

func (s *fakeSession) Marked(partition int32) int64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.marked[partition]
}

type fakeClaim struct {
	sarama.ConsumerGroupClaim
	partition int32
	messages  chan *sarama.ConsumerMessage
}

func (c *fakeClaim) Partition() int32                         { return c.partition }
func (c *fakeClaim) Messages() <-chan *sarama.ConsumerMessage { return c.messages }

// startClaim feeds offsets [from, to) of partition to the consumer as one
// claim. The claim stays assigned until the returned func is called, which
// returns once ConsumeClaim has returned.
func startClaim(c *Consumer, session *fakeSession, partition int32, from, to int64) (revoke func()) {
	claim := &fakeClaim{partition: partition, messages: make(chan *sarama.ConsumerMessage, to-from)}
	for offset := from; offset < to; offset++ {
		claim.messages <- &sarama.ConsumerMessage{Partition: partition, Offset: offset, Value: []byte("v")}
	}
	done := make(chan struct{})
	go func() {
		(&groupHandler{c: c}).ConsumeClaim(session, claim)
		close(done)
	}()
	return func() {
		close(claim.messages)
		<-done
	}
}

func waitFor(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timeout waiting for %s", what)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func (c *Consumer) flush() {
	c.lock.Lock()
	defer c.lock.Unlock()
	c.flushLocked()
}

// countingHandler counts handled messages
func countingHandler() (HandlerFunc, *atomic.Int64) {
	n := &atomic.Int64{}
	return func(partition int32, offset int64, data []byte, key string) { n.Add(1) }, n
}

func TestConsumerCommitsAgainAfterPartitionComesBack(t *testing.T) {
	handler, handled := countingHandler()
	c := newConsumer(nil, "group", "topic", handler, true)
	defer c.Close()

	// generation 1: this consumer owns partition 0 and handles 0..9
	s1 := newFakeSession()
	revoke := startClaim(c, s1, 0, 0, 10)
	waitFor(t, "first claim handled", func() bool { return handled.Load() == 10 })
	revoke() // rebalance: partition 0 goes to another consumer
	if got := s1.Marked(0); got != 10 {
		t.Fatalf("generation 1: expect offset 10 marked, got %d", got)
	}

	// another consumer handled 10..19 meanwhile, partition 0 comes back at 20
	s2 := newFakeSession()
	revoke = startClaim(c, s2, 0, 20, 30)
	defer revoke()
	waitFor(t, "second claim handled", func() bool { return handled.Load() == 20 })
	c.flush()
	if got := s2.Marked(0); got != 30 {
		t.Fatalf("generation 2: expect offset 30 marked, got %d (commit stuck at the old claim)", got)
	}
}

func TestConsumerPartitionAddedAfterStart(t *testing.T) {
	handler, handled := countingHandler()
	c := newConsumer(nil, "group", "topic", handler, true)
	defer c.Close()

	s := newFakeSession()
	defer startClaim(c, s, 0, 0, 5)()
	defer startClaim(c, s, 120, 0, 5)() // a partition that did not exist at startup
	waitFor(t, "messages handled", func() bool { return handled.Load() == 10 })
	c.flush()
	if s.Marked(0) != 5 || s.Marked(120) != 5 {
		t.Fatalf("expect both partitions marked at 5, got %d %d", s.Marked(0), s.Marked(120))
	}
}

func TestConsumerCommitOutOfOrder(t *testing.T) {
	c := newConsumer(nil, "group", "topic", func(int32, int64, []byte, string) {}, false)
	defer c.Close()

	s := newFakeSession()
	claim := &fakeClaim{partition: 0, messages: make(chan *sarama.ConsumerMessage, 3)}
	for offset := int64(100); offset < 103; offset++ {
		claim.messages <- &sarama.ConsumerMessage{Partition: 0, Offset: offset}
	}
	go (&groupHandler{c: c}).ConsumeClaim(s, claim)
	waitFor(t, "claim started", func() bool { c.lock.Lock(); defer c.lock.Unlock(); return c.claims[0] != nil })

	c.Commit(0, 102)
	c.Commit(0, 101)
	c.flush()
	if got := s.Marked(0); got != 0 {
		t.Fatalf("offset 100 is not committed yet, nothing must be marked, got %d", got)
	}
	c.Commit(0, 100)
	c.flush()
	if got := s.Marked(0); got != 103 {
		t.Fatalf("expect 103 marked, got %d", got)
	}
}

func TestConsumerCommitNeverBlocks(t *testing.T) {
	c := newConsumer(nil, "group", "topic", func(int32, int64, []byte, string) {}, false)

	done := make(chan struct{})
	go func() {
		for i := range 100_000 {
			c.Commit(7, int64(i)) // partition never claimed
		}
		c.Close()
		for i := range 100_000 {
			c.Commit(7, int64(i)) // after close
		}
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("Commit blocked")
	}
}

func TestConsumerCloseWaitsHandlersAndCommits(t *testing.T) {
	release := make(chan struct{})
	started := make(chan struct{}, 1)
	handled := &atomic.Int64{}
	c := newConsumer(nil, "group", "topic", func(partition int32, offset int64, data []byte, key string) {
		if offset == 0 {
			started <- struct{}{}
			<-release // slow handler
		}
		handled.Add(1)
	}, true)

	s := newFakeSession()
	claim := &fakeClaim{partition: 0, messages: make(chan *sarama.ConsumerMessage, 10)}
	for offset := int64(0); offset < 10; offset++ {
		// same key: handled one by one, so 1..9 are queued behind 0
		claim.messages <- &sarama.ConsumerMessage{Partition: 0, Offset: offset, Key: []byte("k")}
	}
	go (&groupHandler{c: c}).ConsumeClaim(s, claim)
	<-started

	closed := make(chan struct{})
	go func() {
		c.Close()
		c.Close() // closing twice must not block
		close(closed)
	}()

	select {
	case <-closed:
		t.Fatal("Close must wait for the running handler")
	case <-time.After(100 * time.Millisecond):
	}
	close(release)
	select {
	case <-closed:
	case <-time.After(5 * time.Second):
		t.Fatal("Close did not return")
	}

	if got := handled.Load(); got != 1 {
		t.Fatalf("queued messages must not be handled after Close, handled %d", got)
	}
	if got := s.Marked(0); got != 1 {
		t.Fatalf("expect the handled offset 0 committed (marked 1) on Close, got %d", got)
	}
}
