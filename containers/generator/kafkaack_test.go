package main

import (
	"context"
	"regexp"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kfake"
	"github.com/twmb/franz-go/pkg/kgo"
)

// kafka_ack produces the http_ack lines to a topic, one record each, and counts
// a line once the broker acknowledged it. Each CONN id's acknowledged lines are
// then exactly SEQ 0 to acked-1, each in the topic once, so the harness can judge
// a subject that reads the topic as it judges one that takes http_ack posts.
func TestKafkaAckProducesTheAcknowledgedLinesOnceEach(t *testing.T) {
	cluster, err := kfake.NewCluster(kfake.NumBrokers(1), kfake.SeedTopics(3, "in"))
	if err != nil {
		t.Fatal(err)
	}
	defer cluster.Close()

	t.Setenv("GENERATOR_HTTP_BATCH", "5")
	t.Setenv("GENERATOR_MARK_TRIES", "true")
	t.Setenv("GENERATOR_DRAIN_TIMEOUT", "5s")
	cfg := config{
		Mode: "kafka_ack", Target: strings.Join(cluster.ListenAddrs(), ","), KafkaTopic: "in",
		Rate: 500, Duration: 400 * time.Millisecond, LineSize: 80, Connections: 2,
	}
	acked, _, err := runHTTPAck(cfg, &sendClock{})
	if err != nil {
		t.Fatalf("runHTTPAck: %v", err)
	}
	res := lastAckResult
	if acked == 0 || res == nil || res.LinesAcked != acked {
		t.Fatalf("acked %d, summary %+v", acked, res)
	}
	if len(res.Targets) != 1 || res.Targets[0] != "kafka:in" {
		t.Fatalf("targets = %v, want the topic", res.Targets)
	}
	if res.LinesUnacked != 0 || res.Failures != 0 {
		t.Fatalf("unacknowledged %d, failures %d", res.LinesUnacked, res.Failures)
	}

	// Read the topic back
	client, err := kgo.NewClient(kgo.SeedBrokers(cluster.ListenAddrs()...), kgo.ConsumeTopics("in"),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()))
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	seen := map[string]int{}
	var read int64
	deadline := time.Now().Add(10 * time.Second)
	for read < acked && time.Now().Before(deadline) {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		fetches := client.PollFetches(ctx)
		cancel()
		fetches.EachRecord(func(r *kgo.Record) {
			read++
			m := ackLineRE.FindSubmatch(r.Value)
			if m == nil {
				t.Errorf("a record is no ack line: %q", r.Value)
				return
			}
			if !strings.Contains(string(r.Value), " TRY=1 ") {
				t.Errorf("a line of a first produce is not marked TRY=1: %q", r.Value)
			}
			seen[string(m[1])+"/"+string(m[2])]++
		})
	}
	if read != acked {
		t.Fatalf("the topic holds %d records, want the %d acknowledged lines", read, acked)
	}

	for conn, n := range res.AckedPerConn {
		for seq := range n {
			key := conn + "/" + strconv.FormatInt(seq, 10)
			if seen[key] != 1 {
				t.Errorf("line %s is in the topic %d times, want once", key, seen[key])
			}
		}
	}
}

// GENERATOR_KAFKA_PARTITIONER=round_robin spreads a slow load over every
// partition of the topic.
func TestKafkaAckSpreadsALoadOverEveryPartitionWhenAsked(t *testing.T) {
	cluster, err := kfake.NewCluster(kfake.NumBrokers(1), kfake.SeedTopics(4, "in"))
	if err != nil {
		t.Fatal(err)
	}
	defer cluster.Close()

	t.Setenv("GENERATOR_HTTP_BATCH", "1")
	t.Setenv("GENERATOR_DRAIN_TIMEOUT", "5s")
	t.Setenv("GENERATOR_KAFKA_PARTITIONER", "round_robin")
	cfg := config{
		Mode: "kafka_ack", Target: strings.Join(cluster.ListenAddrs(), ","), KafkaTopic: "in",
		Rate: 100, Duration: 300 * time.Millisecond, LineSize: 64, Connections: 1,
	}
	acked, _, err := runHTTPAck(cfg, &sendClock{})
	if err != nil || acked < 8 {
		t.Fatalf("runHTTPAck: %d acknowledged, %v", acked, err)
	}

	client, err := kgo.NewClient(kgo.SeedBrokers(cluster.ListenAddrs()...), kgo.ConsumeTopics("in"),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()))
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	partitions := map[int32]bool{}
	var read int64
	for deadline := time.Now().Add(10 * time.Second); read < acked && time.Now().Before(deadline); {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		client.PollFetches(ctx).EachRecord(func(r *kgo.Record) {
			read++
			partitions[r.Partition] = true
		})
		cancel()
	}
	if len(partitions) != 4 {
		t.Fatalf("the records went to %d of the 4 partitions", len(partitions))
	}
}

// readMarked reads every record of topic in, and answers how often each
// CONN/SEQ is in it, and each CONN/SEQ/TRY.
func readMarked(t *testing.T, addrs []string, want int64) (lines, tries map[string]int, total int64) {
	t.Helper()

	client, err := kgo.NewClient(kgo.SeedBrokers(addrs...), kgo.ConsumeTopics("in"), kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()))
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()

	tryRE := regexp.MustCompile(` TRY=(\d+) `)
	lines, tries = map[string]int{}, map[string]int{}
	quiet := 0
	for deadline := time.Now().Add(20 * time.Second); time.Now().Before(deadline) && quiet < 3; {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		n := 0
		client.PollFetches(ctx).EachRecord(func(r *kgo.Record) {
			n++
			total++
			m, tr := ackLineRE.FindSubmatch(r.Value), tryRE.FindSubmatch(r.Value)
			if m == nil || tr == nil {
				t.Errorf("a record is no marked ack line: %q", r.Value)
				return
			}
			key := string(m[1]) + "/" + string(m[2])
			lines[key]++
			tries[key+"/"+string(tr[1])]++
		})
		cancel()
		if n == 0 && total >= want {
			quiet++
		}
	}

	return lines, tries, total
}

// A produce that fails is not counted: the generator produces the batch again
// under the next try, and counts it once the broker acknowledged it. Every
// acknowledged line is in the topic, and no line is in it twice under one try.
// The timeout here is shorter than the producer's linger, so some produces fail
// before they are sent. Counted anyway, a failed produce would make the judge
// blame the subject for lines that never reached the topic. (Written by the
// review of #97.)
func TestKafkaAckAProduceThatFailsIsNotCounted(t *testing.T) {
	cluster, err := kfake.NewCluster(kfake.NumBrokers(1), kfake.SeedTopics(1, "in"))
	if err != nil {
		t.Fatal(err)
	}
	defer cluster.Close()

	t.Setenv("GENERATOR_HTTP_BATCH", "5")
	t.Setenv("GENERATOR_MARK_TRIES", "true")
	t.Setenv("GENERATOR_HTTP_TIMEOUT", "2ms")
	t.Setenv("GENERATOR_RETRY_BACKOFF", "20ms")
	t.Setenv("GENERATOR_DRAIN_TIMEOUT", "1s")
	cfg := config{
		Mode: "kafka_ack", Target: strings.Join(cluster.ListenAddrs(), ","), KafkaTopic: "in",
		Rate: 100, Duration: 300 * time.Millisecond, LineSize: 80, Connections: 1,
	}
	acked, _, err := runHTTPAck(cfg, &sendClock{})
	if err != nil {
		t.Fatalf("runHTTPAck: %v", err)
	}
	res := lastAckResult
	lines, tries, total := readMarked(t, cluster.ListenAddrs(), acked)
	t.Logf("%d acknowledged, %d failures, %d records in the topic", acked, res.Failures, total)
	for key, n := range tries {
		if n > 1 {
			t.Errorf("line and try %s is in the topic %d times: the generator made a copy that its marks can't tell from the subject's", key, n)
		}
	}
	for conn, n := range res.AckedPerConn {
		for seq := range n {
			if lines[conn+"/"+strconv.FormatInt(seq, 10)] == 0 {
				t.Errorf("acknowledged line %s/%d is not in the topic", conn, seq)
			}
		}
	}
	if res.Failures == 0 {
		t.Error("no produce failed, so the test shows nothing")
	}
}
