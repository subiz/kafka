package kafka

import (
	"testing"

	"github.com/IBM/sarama"
)

func TestQueueKey(t *testing.T) {
	keyed := &sarama.ConsumerMessage{Key: []byte("user-1"), Partition: 2, Offset: 10}
	if got := queueKey(keyed); got != "user-1" {
		t.Fatalf("keyed message must be queued by its key, got %q", got)
	}

	// keyless messages are spread over keylessLanes lanes per partition
	lanes := map[string]bool{}
	for offset := int64(0); offset < 1000; offset++ {
		lanes[queueKey(&sarama.ConsumerMessage{Partition: 2, Offset: offset})] = true
	}
	if len(lanes) != keylessLanes {
		t.Fatalf("expect %d lanes, got %d", keylessLanes, len(lanes))
	}

	a := queueKey(&sarama.ConsumerMessage{Partition: 1, Offset: 5})
	b := queueKey(&sarama.ConsumerMessage{Partition: 2, Offset: 5})
	if a == b {
		t.Fatal("keyless messages of different partitions must not share a lane")
	}
}
