package kafka

import (
	"context"
	"encoding/json"
	"fmt"
	"math/rand"
	"os/exec"
	"sync"
	"testing"
	"time"

	"github.com/IBM/sarama"
)

var testbroker = "127.0.0.1:9092"

type TestJob struct {
	Id       string
	Key      string
	Duration int
}

type TestHandler struct {
	*sync.Mutex
	Start      int64
	HandleLogs map[string]int64 // jobid -> executed
	DupCount   int
	TotalCalls int
	TotalJobs  int
}

func NewTestHandler() (func(string, any), func() *TestHandler) {
	deltaT := 10
	th := &TestHandler{Mutex: &sync.Mutex{}, HandleLogs: map[string]int64{}}
	return func(key string, payload any) {
			job := payload.(*TestJob)
			th.Lock()
			if th.Start == 0 {
				th.Start = time.Now().UnixMilli()
			}
			if th.HandleLogs[job.Id] != 0 {
				th.DupCount++
			} else {
				th.HandleLogs[job.Id] = time.Now().UnixMilli()
			}
			th.TotalCalls++
			th.TotalJobs = len(th.HandleLogs)
			th.Unlock()
			time.Sleep(time.Duration(job.Duration*deltaT) * time.Millisecond)
		}, func() *TestHandler {
			return th
		}
}

type JobGenerator struct {
	TotalJobs int
	TotalKeys int
}

func NewJobGenerator(idprefix string, totalJobs, totalKeys int) chan *TestJob {
	if totalKeys < 1 {
		totalKeys = 1
	}
	ch := make(chan *TestJob, 10)

	keys := make([]string, totalKeys)
	for i := range totalKeys {
		keys[i] = fmt.Sprintf("key-%d-%d-%d", time.Now().UnixNano(), rand.Intn(int(time.Now().UnixMilli())), i)
	}

	if totalJobs <= 0 {
		go close(ch)
		return ch
	}

	go func() {
		defer close(ch)
		for i := range totalJobs {
			time.Sleep(2 * time.Millisecond)
			num := rand.Intn(totalKeys)
			key := keys[num]
			ch <- &TestJob{
				Key:      key,
				Id:       fmt.Sprintf("%s-%08d", idprefix, i),
				Duration: int(rand.Intn(10)),
			}
		}
	}()
	return ch
}

func SetupConsumerTest() string {
	topic := fmt.Sprintf("testtopic-%d", time.Now().UnixNano()) // see ./setuptest.sh
	output, err := exec.Command("/bin/bash", "./setuptest.sh", topic).CombinedOutput()
	if err != nil {
		fmt.Println("OUT", string(output))
		panic(err)
	}
	return topic
}

// committedOffsets returns, for every partition of topic, the latest offset
// and the offset committed by consumergroup.
func committedOffsets(topic, consumergroup string) (latest, committed map[int32]int64, err error) {
	client, err := sarama.NewClient([]string{testbroker}, newConsumerConfig())
	if err != nil {
		return nil, nil, err
	}
	admin, err := sarama.NewClusterAdminFromClient(client) // admin.Close closes client too
	if err != nil {
		client.Close()
		return nil, nil, err
	}
	defer admin.Close()

	partitions, err := client.Partitions(topic)
	if err != nil {
		return nil, nil, err
	}

	latest = map[int32]int64{}
	for _, partition := range partitions {
		offset, err := client.GetOffset(topic, partition, sarama.OffsetNewest)
		if err != nil {
			return nil, nil, err
		}
		latest[partition] = offset
	}

	groupOffsets, err := admin.ListConsumerGroupOffsets(consumergroup, map[string][]int32{topic: partitions})
	if err != nil {
		return nil, nil, err
	}
	committed = map[int32]int64{}
	for _, partition := range partitions {
		committed[partition] = -1
		if block := groupOffsets.GetBlock(topic, partition); block != nil {
			committed[partition] = block.Offset
		}
	}
	return latest, committed, nil
}

// makeSureConsumedAllMessages waits (up to timeout) until consumergroup has
// committed every message of topic, then reports the partitions that lag.
func makeSureConsumedAllMessages(t *testing.T, topic, consumergroup string, timeout time.Duration) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for {
		latest, committed, err := committedOffsets(topic, consumergroup)
		if err != nil {
			t.Fatalf("cannot read offsets: %v", err)
		}

		var missing []string
		for partition, offset := range latest {
			if committed[partition] != offset {
				missing = append(missing, fmt.Sprintf("partition %d: expect %d, got %d", partition, offset, committed[partition]))
			}
		}
		if len(missing) == 0 {
			return
		}
		if time.Now().After(deadline) {
			for _, m := range missing {
				t.Errorf("MISSING OFFSET OF %s", m)
			}
			return
		}
		time.Sleep(time.Second)
	}
}

// publishJobs publishes all jobs from the generator to topic and marks done
// when it is finished.
func publishJobs(topic string, jobchan chan *TestJob, done *sync.WaitGroup) {
	defer done.Done()
	for job := range jobchan {
		b, _ := json.Marshal(job)
		if _, _, err := PublishContext(context.Background(), testbroker, topic, b, job.Key); err != nil {
			panic(err)
		}
	}
}

func newJobHandler(handlerf func(string, any)) HandlerFunc {
	return func(partition int32, offset int64, data []byte, key string) {
		job := &TestJob{}
		json.Unmarshal(data, job)
		handlerf(key, job)
	}
}

// waitAllJobs blocks until the handler has seen totalJobs distinct jobs.
func waitAllJobs(t *testing.T, statf func() *TestHandler, totalJobs int, timeout time.Duration) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for {
		time.Sleep(5 * time.Second)
		status := statf()
		status.Lock()
		dup, calls, jobs := status.DupCount, status.TotalCalls, status.TotalJobs
		status.Unlock()
		fmt.Println("PROGRESS", "DUP", dup, "TOTAL CALLS", calls, "TOTALJOB", jobs)
		if jobs == totalJobs {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("timeout: handled %d/%d jobs", jobs, totalJobs)
		}
	}
}

func TestConsumerNormal(t *testing.T) {
	topic := SetupConsumerTest()
	consumergroup := "consumer1"
	totalRandomJobs, totalHotJobs := 10_000, 2_000

	published := &sync.WaitGroup{}
	published.Add(2)
	go publishJobs(topic, NewJobGenerator("normal", totalRandomJobs, totalRandomJobs/10), published)
	go publishJobs(topic, NewJobGenerator("hot", totalHotJobs, totalHotJobs/500), published) // hot keys

	handlerf, statf := NewTestHandler()
	consumer, err := Consume(testbroker, consumergroup, topic, newJobHandler(handlerf))
	if err != nil {
		t.Fatal(err)
	}
	defer consumer.CloseAsync()

	published.Wait()
	waitAllJobs(t, statf, totalRandomJobs+totalHotJobs, 5*time.Minute)
	makeSureConsumedAllMessages(t, topic, consumergroup, time.Minute)
}

// TestConsumerCrashingConsumer stops the consumer at random moments while it
// is busy and starts a new one, one consumer at a time. Every message must
// still be handled (duplicates are allowed) and committed in the end.
func TestConsumerCrashingConsumer(t *testing.T) {
	topic := SetupConsumerTest()
	consumergroup := "consumer1"
	totalRandomJobs, totalHotJobs := 10_000, 200

	published := &sync.WaitGroup{}
	published.Add(2)
	go publishJobs(topic, NewJobGenerator("normal", totalRandomJobs, totalRandomJobs/10), published)
	go publishJobs(topic, NewJobGenerator("hot", totalHotJobs, totalHotJobs/500), published) // hot keys

	handlerf, statf := NewTestHandler()
	stop := make(chan struct{})
	lastConsumer := make(chan *Consumer, 1)
	restarts := 0
	go func() {
		for {
			consumer, err := Consume(testbroker, consumergroup, topic, newJobHandler(handlerf))
			if err != nil {
				t.Error(err)
				close(lastConsumer)
				return
			}

			select {
			case <-stop: // keep the last consumer alive so it can commit
				lastConsumer <- consumer
				return
			case <-time.After(time.Duration(5+rand.Intn(10)) * time.Second):
			}

			restarts++
			fmt.Println("CRASHED", restarts, "RESTART IN 2sec...")
			consumer.Close()
			time.Sleep(2 * time.Second)
		}
	}()

	published.Wait()
	waitAllJobs(t, statf, totalRandomJobs+totalHotJobs, 10*time.Minute)
	close(stop)
	consumer := <-lastConsumer
	if consumer == nil {
		return
	}
	defer consumer.CloseAsync()

	if restarts == 0 {
		t.Error("consumer was never restarted, the test did not exercise anything")
	}
	makeSureConsumedAllMessages(t, topic, consumergroup, time.Minute)
}
