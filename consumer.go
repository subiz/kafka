package kafka

import (
	"context"
	"errors"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/IBM/sarama"
	"github.com/subiz/executor/v2"
	"github.com/subiz/log"
	"github.com/subiz/squasher/v2"
)

type HandlerFunc func(partition int32, offset int64, data []byte, key string)

// CommitOffset is kept for backward compatibility, it is not used anymore.
type CommitOffset struct {
	Partition int32
	Offset    int64
}

// variables so tests can shorten them
var (
	flushInterval    = 3 * time.Second  // how often handled offsets are marked to kafka
	lagCheckInterval = 5 * time.Minute  // how often the consumer group lag is checked
	closeTimeout     = 30 * time.Second // how long Close waits for running handlers
	retryInterval    = 10 * time.Second // wait before joining the group again after an error
)

const (
	lagAlertThreshold = 50_000
	slowHandlerMs     = 300_000
)

// Consume starts consuming topic in consumerGroup. The offset of a message is
// committed as soon as handleFunc returns.
func Consume(broker, consumerGroup, topic string, handleFunc HandlerFunc) (*Consumer, error) {
	return startConsumer(broker, consumerGroup, topic, handleFunc, true)
}

// ConsumeAsync is like Consume, but offsets are only committed when the caller
// calls Consumer.Commit, which can happen later, from any goroutine.
func ConsumeAsync(broker, consumerGroup, topic string, handleFunc HandlerFunc) (*Consumer, error) {
	return startConsumer(broker, consumerGroup, topic, handleFunc, false)
}

// Consumer consumes a topic with a consumer group.
//
//   - messages with the same key are handled one by one, in order
//   - an offset is committed only when it and every offset before it in the
//     same partition have been committed (Commit)
//   - delivery is at-least-once: a message can be handled more than once
//     after a crash, a restart or a rebalance
type Consumer struct {
	topic         string
	consumerGroup string
	brokers       []string
	handleFunc    HandlerFunc
	autoCommit    bool

	group  sarama.ConsumerGroup // nil in unit tests
	queue  *executor.JobQueue
	ctx    context.Context
	cancel context.CancelFunc

	closing   atomic.Bool
	closeOnce sync.Once
	pending   atomic.Int64 // messages queued in or being handled by the executor

	lock   sync.Mutex
	claims map[int32]*claimState // the current claim of each partition
	slow   map[string]int64      // "partition.offset" -> handling start time (ms)
}

// claimState tracks the handled offsets of one claim: one partition assigned
// to this consumer during one consumer group generation. A new claim of the
// same partition (after a rebalance) gets a new state.
type claimState struct {
	partition int32
	session   sarama.ConsumerGroupSession
	sq        *squasher.Squasher

	// guarded by Consumer.lock
	markable int64 // every offset <= markable has been committed
	marked   int64 // highest offset passed to session.MarkOffset
}

type job struct {
	msg   *sarama.ConsumerMessage
	claim *claimState
}

func newConsumer(brokers []string, consumerGroup, topic string, handleFunc HandlerFunc, autoCommit bool) *Consumer {
	ctx, cancel := context.WithCancel(context.Background())
	c := &Consumer{
		topic:         topic,
		consumerGroup: consumerGroup,
		brokers:       brokers,
		handleFunc:    handleFunc,
		autoCommit:    autoCommit,
		ctx:           ctx,
		cancel:        cancel,
		claims:        map[int32]*claimState{},
		slow:          map[string]int64{},
	}
	c.queue = executor.New(c.handleBatch)
	return c
}

func startConsumer(broker, consumerGroup, topic string, handleFunc HandlerFunc, autoCommit bool) (*Consumer, error) {
	if topic == "" {
		return nil, log.EMissingId("topic")
	}
	brokers := splitBrokers(broker)
	config := newConsumerConfig()

	// fail fast when the topic does not exist or the brokers are unreachable
	pclient, err := sarama.NewClient(brokers, config)
	if err != nil {
		return nil, err
	}
	_, err = pclient.Partitions(topic)
	pclient.Close()
	if err != nil {
		return nil, err
	}

	group, err := sarama.NewConsumerGroup(brokers, consumerGroup, config)
	if err != nil {
		return nil, err
	}

	c := newConsumer(brokers, consumerGroup, topic, handleFunc, autoCommit)
	c.group = group
	go c.consumeLoop()
	go c.flushLoop()
	go c.lagLoop()
	return c, nil
}

// consumeLoop (re)joins the consumer group until the consumer is closed.
func (c *Consumer) consumeLoop() {
	handler := &groupHandler{c: c}
	for {
		// Consume returns at every server-side rebalance, it must be called
		// again to get the new claims
		err := c.group.Consume(c.ctx, []string{c.topic}, handler)
		if c.ctx.Err() != nil || errors.Is(err, sarama.ErrClosedConsumerGroup) {
			return
		}
		if err != nil {
			log.Err("subiz", err, "KAFKA ERR", c.topic, c.consumerGroup)
			select {
			case <-c.ctx.Done():
				return
			case <-time.After(retryInterval):
			}
		}
	}
}

// flushLoop periodically marks committed offsets and reports slow handlers.
func (c *Consumer) flushLoop() {
	ticker := time.NewTicker(flushInterval)
	defer ticker.Stop()
	for {
		select {
		case <-c.ctx.Done():
			return
		case <-ticker.C:
		}

		now := time.Now().UnixMilli()
		slow := map[string]int64{}
		c.lock.Lock()
		c.flushLocked()
		for k, created := range c.slow {
			if now-created > slowHandlerMs {
				slow[k] = now - created
				delete(c.slow, k) // report once
			}
		}
		c.lock.Unlock()

		for k, dur := range slow {
			log.Track(context.Background(), "slow-kafka", "topic", c.topic, "consumer-group", c.consumerGroup, "partition.offset", k, "sec", dur/1000)
		}
	}
}

// lagLoop periodically alerts when the consumer group lags too much. It runs
// in its own goroutine since it talks to kafka and can be slow.
func (c *Consumer) lagLoop() {
	ticker := time.NewTicker(lagCheckInterval)
	defer ticker.Stop()
	for {
		select {
		case <-c.ctx.Done():
			return
		case <-ticker.C:
		}

		c.lock.Lock()
		hasClaims := len(c.claims) > 0
		c.lock.Unlock()
		if !hasClaims {
			continue
		}
		lag, err := getConsumerGroupLag(c.brokers, c.consumerGroup, c.topic)
		if lag > lagAlertThreshold || err != nil {
			log.Track(context.Background(), "kafka-lag", "topic", c.topic, "consumer-group", c.consumerGroup, "lag", lag, "err", err)
		}
	}
}

// Commit tells that the message at (partition, offset) has been handled. It
// never blocks. Commits for a partition that is no longer assigned to this
// consumer are dropped: the message will be delivered again.
func (c *Consumer) Commit(partition int32, offset int64) {
	c.lock.Lock()
	claim := c.claims[partition]
	c.lock.Unlock()
	if claim == nil {
		return
	}

	next := claim.sq.Mark(offset)
	c.lock.Lock()
	if next > claim.markable {
		claim.markable = next
	}
	c.lock.Unlock()
}

// flushLocked marks the committed offsets of every current claim.
// Caller must hold c.lock.
func (c *Consumer) flushLocked() {
	for _, claim := range c.claims {
		c.flushClaimLocked(claim)
	}
}

func (c *Consumer) flushClaimLocked(claim *claimState) {
	if claim.markable <= claim.marked {
		return
	}
	// kafka stores the offset of the next message to read
	claim.session.MarkOffset(c.topic, claim.partition, claim.markable+1, "")
	claim.marked = claim.markable
}

// Close stops consuming. It waits (up to 30 seconds) for the running handlers
// to return, then commits the handled offsets. Messages that are queued but not
// started yet are not handled, they will be delivered again.
// Close can be called many times, from any goroutine.
func (c *Consumer) Close() {
	c.closeOnce.Do(func() {
		c.closing.Store(true)
		deadline := time.Now().Add(closeTimeout)
		for c.pending.Load() > 0 && time.Now().Before(deadline) {
			time.Sleep(20 * time.Millisecond)
		}

		c.lock.Lock()
		c.flushLocked()
		c.lock.Unlock()

		c.cancel()
		if c.group != nil {
			// releases the session, which commits the marked offsets
			if err := c.group.Close(); err != nil {
				log.Err("subiz", err, "msg", "cannot close kafka consumer group", "topic", c.topic, "consumer-group", c.consumerGroup)
			}
		}
		// c.queue.Shutdown() is not called: executor/v2 writes its state without
		// synchronization, racing with its own cleanup goroutine. Queued jobs are
		// skipped anyway since c.closing is set.
	})
}

// CloseAsync is like Close but does not wait.
func (c *Consumer) CloseAsync() {
	go c.Close()
}

// startClaim registers a new claim for the partition of msg, its first message.
func (c *Consumer) startClaim(session sarama.ConsumerGroupSession, msg *sarama.ConsumerMessage) *claimState {
	sq := squasher.NewSquasher()
	sq.Init(msg.Offset) // offsets before the first delivered one are already committed
	claim := &claimState{
		partition: msg.Partition,
		session:   session,
		sq:        sq,
		markable:  msg.Offset - 1,
		marked:    msg.Offset - 1,
	}
	c.lock.Lock()
	c.claims[msg.Partition] = claim
	c.lock.Unlock()
	return claim
}

// endClaim marks the last committed offsets of claim, while its session is
// still alive, then forgets it.
func (c *Consumer) endClaim(claim *claimState) {
	c.lock.Lock()
	defer c.lock.Unlock()
	c.flushClaimLocked(claim)
	if c.claims[claim.partition] == claim {
		delete(c.claims, claim.partition)
	}
}

func (c *Consumer) isCurrent(claim *claimState) bool {
	c.lock.Lock()
	defer c.lock.Unlock()
	return c.claims[claim.partition] == claim
}

// handleBatch is the executor handler: payloads share the same queue key and
// are handled sequentially, see queueKey
func (c *Consumer) handleBatch(_ string, payloads []any) {
	for _, payload := range payloads {
		c.handle(payload.(*job))
		c.pending.Add(-1)
	}
}

func (c *Consumer) handle(j *job) {
	// skip messages of a claim that has ended (rebalance) or when closing:
	// they are not committed, so kafka delivers them again
	if c.closing.Load() || !c.isCurrent(j.claim) {
		return
	}
	msg := j.msg
	if j.claim.sq.Check(msg.Offset) {
		return // already handled
	}

	pk := strconv.Itoa(int(msg.Partition)) + "." + strconv.Itoa(int(msg.Offset))
	c.lock.Lock()
	c.slow[pk] = time.Now().UnixMilli()
	c.lock.Unlock()

	c.handleFunc(msg.Partition, msg.Offset, msg.Value, string(msg.Key))

	c.lock.Lock()
	delete(c.slow, pk)
	c.lock.Unlock()

	if c.autoCommit {
		c.Commit(msg.Partition, msg.Offset)
	}
}

// groupHandler implements sarama.ConsumerGroupHandler for a Consumer
type groupHandler struct{ c *Consumer }

func (*groupHandler) Setup(sarama.ConsumerGroupSession) error   { return nil }
func (*groupHandler) Cleanup(sarama.ConsumerGroupSession) error { return nil }

// ConsumeClaim reads the messages of one claimed partition until the claim is
// revoked or the session ends.
func (h *groupHandler) ConsumeClaim(session sarama.ConsumerGroupSession, claim sarama.ConsumerGroupClaim) error {
	c := h.c
	var state *claimState
	defer func() {
		if state != nil {
			c.endClaim(state)
		}
	}()

	for {
		select {
		case msg, more := <-claim.Messages():
			if !more {
				return nil
			}
			if c.closing.Load() {
				continue // not handled nor committed, will be delivered again
			}
			if state == nil {
				state = c.startClaim(session, msg)
			}
			c.pending.Add(1)
			c.queue.Add(queueKey(msg), &job{msg: msg, claim: state})
		// Should return when `session.Context()` is done.
		// If not, will raise `ErrRebalanceInProgress` or `read tcp <ip>:<port>: i/o timeout` when kafka rebalance. see:
		// https://github.com/Shopify/sarama/issues/1192
		case <-session.Context().Done():
			return nil
		}
	}
}

// keylessLanes is the number of parallel lanes per partition for messages
// without a key. Those messages have no ordering requirement, so they are
// spread over several lanes instead of all being queued behind key "".
const keylessLanes = 32

// queueKey returns the executor key of message: messages with the same key are
// handled one by one, in order.
func queueKey(message *sarama.ConsumerMessage) string {
	if len(message.Key) > 0 {
		return string(message.Key)
	}
	lane := message.Offset % keylessLanes
	return "\x00nokey." + strconv.Itoa(int(message.Partition)) + "." + strconv.Itoa(int(lane))
}

// return max number of uncommit kafka messages for all partitions in a topic
func getConsumerGroupLag(brokers []string, consumerGroup, topic string) (int, error) {
	client, err := sarama.NewClient(brokers, newConsumerConfig())
	if err != nil {
		return 0, err
	}
	// closing the admin also closes the client
	admin, err := sarama.NewClusterAdminFromClient(client)
	if err != nil {
		client.Close()
		return 0, err
	}
	defer admin.Close()

	partitions, err := client.Partitions(topic)
	if err != nil {
		return 0, err
	}
	if len(partitions) == 0 {
		return 0, nil
	}

	topicParts := map[string][]int32{topic: partitions}
	groupOffsets, err := admin.ListConsumerGroupOffsets(consumerGroup, topicParts)
	if err != nil {
		return 0, err
	}

	maxLag := int64(0)
	for _, partition := range partitions {
		latestOffset, err := client.GetOffset(topic, partition, sarama.OffsetNewest)
		if err != nil {
			log.Err("subiz", err, "msg", "failed to get latest offset", "topic", topic, "partition", partition)
			continue
		}

		groupOffset := int64(-1)
		if block := groupOffsets.GetBlock(topic, partition); block != nil {
			groupOffset = block.Offset
		}

		var partitionLag int64
		// when a consumer group is first created, the offset is -1
		if groupOffset == -1 {
			// lag is the total number of messages in the partition
			oldestOffset, err := client.GetOffset(topic, partition, sarama.OffsetOldest)
			if err != nil {
				log.Err("subiz", err, "msg", "failed to get oldest offset", "topic", topic, "partition", partition)
				continue
			}
			partitionLag = latestOffset - oldestOffset
		} else {
			partitionLag = latestOffset - groupOffset
		}

		if partitionLag < 0 {
			partitionLag = 0
		}
		if partitionLag > maxLag {
			maxLag = partitionLag
		}
	}

	return int(maxLag), nil
}
