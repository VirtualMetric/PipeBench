package main

import (
	"bytes"
	"context"
	"errors"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/kinesis"
	"github.com/aws/aws-sdk-go-v2/service/kinesis/types"
)

// fakeStream is a Kinesis stream in memory. It keeps the records that PutRecords
// took, and refuses what refuse says.
type fakeStream struct {
	mu      sync.Mutex
	records [][]byte
	keys    []string
	calls   int
	largest int
	// refuse answers, for the call-th call of n records, how many of them the
	// stream refuses, from the first on, or the error of the whole call. Nil
	// takes every record
	refuse func(call, n int) (int, error)
}

func (f *fakeStream) PutRecords(_ context.Context, input *kinesis.PutRecordsInput, _ ...func(*kinesis.Options)) (*kinesis.PutRecordsOutput, error) {
	f.mu.Lock()
	defer f.mu.Unlock()

	f.calls++
	n := len(input.Records)
	f.largest = max(f.largest, n)
	refused := 0
	if f.refuse != nil {
		r, err := f.refuse(f.calls, n)
		if err != nil {
			return nil, err
		}
		refused = r
	}

	output := &kinesis.PutRecordsOutput{FailedRecordCount: aws.Int32(int32(refused))}
	for i, record := range input.Records {
		if i < refused {
			output.Records = append(output.Records, types.PutRecordsResultEntry{ErrorCode: aws.String("ProvisionedThroughputExceededException")})
			continue
		}
		f.records = append(f.records, bytes.Clone(record.Data))
		f.keys = append(f.keys, aws.ToString(record.PartitionKey))
		output.Records = append(output.Records, types.PutRecordsResultEntry{SequenceNumber: aws.String(strconv.Itoa(len(f.records))), ShardId: aws.String("shardId-000000000000")})
	}

	return output, nil
}

// held answers how often each CONN/SEQ is in the stream, and each CONN/SEQ/TRY.
func (f *fakeStream) held(t *testing.T) (lines, tries map[string]int) {
	t.Helper()
	f.mu.Lock()
	defer f.mu.Unlock()

	tryRE := regexp.MustCompile(` TRY=(\d+) `)
	lines, tries = map[string]int{}, map[string]int{}
	for i, record := range f.records {
		m, tr := ackLineRE.FindSubmatch(record), tryRE.FindSubmatch(record)
		if m == nil || tr == nil {
			t.Errorf("a record is no marked ack line: %q", record)
			continue
		}
		key := string(m[1]) + "/" + string(m[2])
		if want := string(m[1]) + "-" + string(m[2]); f.keys[i] != want {
			t.Errorf("line %s has the partition key %q, not its CONN id and SEQ", key, f.keys[i])
		}
		lines[key]++
		tries[key+"/"+string(tr[1])]++
	}

	return lines, tries
}

// useFakeStream has kinesis_ack put its lines into stream.
func useFakeStream(t *testing.T, stream *fakeStream) {
	t.Helper()

	previous := newKinesisClient
	newKinesisClient = func(config) (kinesisPutter, error) { return stream, nil }
	t.Cleanup(func() { newKinesisClient = previous })
}

// runKinesisAck runs kinesis_ack into the stream "in" for duration, at rate lines
// a second for each of conns workers.
func runKinesisAck(t *testing.T, rate, conns int, duration time.Duration) (int64, *ackResult) {
	t.Helper()

	t.Setenv("GENERATOR_KINESIS_STREAM", "in")
	t.Setenv("GENERATOR_MARK_TRIES", "true")
	cfg := config{
		Mode: "kinesis_ack", Target: "http://localstack:4566",
		Rate: rate, Duration: duration, LineSize: 80, Connections: conns,
	}
	acked, _, err := runHTTPAck(cfg, &sendClock{})
	if err != nil {
		t.Fatalf("runHTTPAck: %v", err)
	}
	if lastAckResult == nil {
		t.Fatal("no summary")
	}

	return acked, lastAckResult
}

// kinesis_ack puts the http_ack lines into a stream, one record each, and counts
// a line once the stream took it. Each CONN id's acknowledged lines are then
// exactly SEQ 0 to acked-1, each in the stream once, so the harness can judge a
// subject that reads the stream as it judges one that takes http_ack posts.
func TestKinesisAckPutsTheAcknowledgedLinesOnceEach(t *testing.T) {
	stream := &fakeStream{}
	useFakeStream(t, stream)
	t.Setenv("GENERATOR_HTTP_BATCH", "5")
	t.Setenv("GENERATOR_DRAIN_TIMEOUT", "5s")

	acked, res := runKinesisAck(t, 500, 2, 400*time.Millisecond)
	if acked == 0 || res.LinesAcked != acked {
		t.Fatalf("acked %d, summary %+v", acked, res)
	}
	if len(res.Targets) != 1 || res.Targets[0] != "kinesis:in" {
		t.Fatalf("targets = %v, want the stream", res.Targets)
	}
	if res.LinesUnacked != 0 || res.Failures != 0 {
		t.Fatalf("unacknowledged %d, failures %d", res.LinesUnacked, res.Failures)
	}

	lines, tries := stream.held(t)
	if int64(len(stream.records)) != acked {
		t.Fatalf("the stream holds %d records, want the %d acknowledged lines", len(stream.records), acked)
	}
	for conn, n := range res.AckedPerConn {
		for seq := range n {
			key := conn + "/" + strconv.FormatInt(seq, 10)
			if lines[key] != 1 || tries[key+"/1"] != 1 {
				t.Errorf("line %s is in the stream %d times, want once under TRY=1", key, lines[key])
			}
		}
	}
}

// A batch that the stream took in part, or not at all, is not counted: the
// generator puts it again whole under the next try, and counts it once the
// stream took every record. Every acknowledged line is in the stream, and no line
// is in it twice under one try. The records that the stream took from a batch
// that it took in part stay in it under the earlier try, which the receivers count
// as resends. Counted anyway, a batch with refused records would make the judge
// blame the subject for lines that never reached the stream.
func TestKinesisAckABatchThatTheStreamDidNotTakeWholeIsNotCounted(t *testing.T) {
	for name, refuse := range map[string]func(call, n int) (int, error){
		"took in part": func(call, n int) (int, error) {
			if call%2 == 0 {
				return n / 2, nil
			}
			return 0, nil
		},
		"took none": func(call, _ int) (int, error) {
			if call%3 == 0 {
				return 0, errors.New("the stream does not answer")
			}
			return 0, nil
		},
	} {
		t.Run(name, func(t *testing.T) {
			stream := &fakeStream{refuse: refuse}
			useFakeStream(t, stream)
			t.Setenv("GENERATOR_HTTP_BATCH", "4")
			t.Setenv("GENERATOR_RETRY_BACKOFF", "5ms")
			t.Setenv("GENERATOR_DRAIN_TIMEOUT", "2s")

			acked, res := runKinesisAck(t, 200, 1, 300*time.Millisecond)
			if res.Failures == 0 {
				t.Fatal("no batch failed, so the test shows nothing")
			}

			lines, tries := stream.held(t)
			for key, n := range tries {
				if n > 1 {
					t.Errorf("line and try %s is in the stream %d times: the generator made a copy that its marks can't tell from the subject's", key, n)
				}
			}
			var counted int64
			for conn, n := range res.AckedPerConn {
				for seq := range n {
					counted++
					if lines[conn+"/"+strconv.FormatInt(seq, 10)] == 0 {
						t.Errorf("acknowledged line %s/%d is not in the stream", conn, seq)
					}
				}
			}
			if counted != acked {
				t.Fatalf("the summary counts %d acknowledged lines, the run %d", counted, acked)
			}
		})
	}
}

// PutRecords takes at most 500 records in a call, so a larger batch goes in calls
// of 500 records at most, and counts once every call was taken.
func TestKinesisAckPutsAtMost500RecordsInACall(t *testing.T) {
	stream := &fakeStream{}
	useFakeStream(t, stream)
	t.Setenv("GENERATOR_HTTP_BATCH", "1200")
	t.Setenv("GENERATOR_DRAIN_TIMEOUT", "5s")

	acked, res := runKinesisAck(t, 3000, 1, 500*time.Millisecond)
	if acked < 1200 {
		t.Fatalf("%d lines acknowledged, fewer than one batch", acked)
	}
	if stream.largest > putRecordsLimit {
		t.Fatalf("a call put %d records, more than PutRecords takes", stream.largest)
	}
	if stream.largest != putRecordsLimit {
		t.Fatalf("the largest call put %d records, not the %d of a full call", stream.largest, putRecordsLimit)
	}
	if int64(len(stream.records)) != acked || res.Failures != 0 {
		t.Fatalf("the stream holds %d records of %d acknowledged lines, with %d failures", len(stream.records), acked, res.Failures)
	}
	if !strings.HasPrefix(string(stream.records[0]), "CONN=") {
		t.Fatalf("a record is no ack line: %q", stream.records[0])
	}
}
