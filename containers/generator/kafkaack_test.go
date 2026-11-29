package main

import (
	"context"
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
