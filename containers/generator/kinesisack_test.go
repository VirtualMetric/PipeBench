package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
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
	// sizes and bytes are each call's records, and their bytes with their keys
	sizes []int
	bytes []int
	// refuse answers, for the call-th call, how many of its records the stream
	// refuses, from the first on, or the error of the whole call. Nil takes every
	// record
	refuse func(call int, records []types.PutRecordsRequestEntry) (int, error)
}

func (f *fakeStream) PutRecords(_ context.Context, input *kinesis.PutRecordsInput, _ ...func(*kinesis.Options)) (*kinesis.PutRecordsOutput, error) {
	f.mu.Lock()
	defer f.mu.Unlock()

	n, size := len(input.Records), 0
	for _, record := range input.Records {
		size += len(record.Data) + len(aws.ToString(record.PartitionKey))
	}
	f.sizes, f.bytes = append(f.sizes, n), append(f.bytes, size)
	refused := 0
	if f.refuse != nil {
		r, err := f.refuse(len(f.sizes), input.Records)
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

// checkAcked fails the test when an acknowledged line is not in the stream, or a
// line is in it twice under one try.
func (f *fakeStream) checkAcked(t *testing.T, acked int64, res *ackResult) {
	t.Helper()

	lines, tries := f.held(t)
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
}

// useFakeStream has kinesis_ack put its lines into stream.
func useFakeStream(t *testing.T, stream *fakeStream) {
	t.Helper()

	previous := newKinesisClient
	newKinesisClient = func(config) (kinesisPutter, error) { return stream, nil }
	t.Cleanup(func() { newKinesisClient = previous })
}

// runKinesisAck runs kinesis_ack into the stream "in" for duration, at rate lines
// a second for each of conns workers, with lines of lineSize bytes.
func runKinesisAck(t *testing.T, rate, conns, lineSize int, duration time.Duration) (int64, *ackResult) {
	t.Helper()

	t.Setenv("GENERATOR_KINESIS_STREAM", "in")
	t.Setenv("GENERATOR_MARK_TRIES", "true")
	cfg := config{
		Mode: "kinesis_ack", Target: "http://localstack:4566",
		Rate: rate, Duration: duration, LineSize: lineSize, Connections: conns,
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

// lineSeq is the SEQ of an ack line, or -1.
func lineSeq(line []byte) int64 {
	m := ackLineRE.FindSubmatch(line)
	if m == nil {
		return -1
	}
	seq, _ := strconv.ParseInt(string(m[2]), 10, 64)

	return seq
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

	acked, res := runKinesisAck(t, 500, 2, 80, 400*time.Millisecond)
	if acked == 0 || res.LinesAcked != acked {
		t.Fatalf("acked %d, summary %+v", acked, res)
	}
	if len(res.Targets) != 1 || res.Targets[0] != "kinesis:in" {
		t.Fatalf("targets = %v, want the stream", res.Targets)
	}
	if res.LinesUnacked != 0 || res.Failures != 0 || res.UntoldResends != 0 {
		t.Fatalf("unacknowledged %d, failures %d, untold resends %d", res.LinesUnacked, res.Failures, res.UntoldResends)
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
	for name, refuse := range map[string]func(call int, records []types.PutRecordsRequestEntry) (int, error){
		"took in part": func(call int, records []types.PutRecordsRequestEntry) (int, error) {
			if call%2 == 0 {
				return len(records) / 2, nil
			}
			return 0, nil
		},
		"took none": func(call int, _ []types.PutRecordsRequestEntry) (int, error) {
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

			acked, res := runKinesisAck(t, 200, 1, 80, 300*time.Millisecond)
			if res.Failures == 0 {
				t.Fatal("no batch failed, so the test shows nothing")
			}
			if res.UntoldResends != 0 {
				t.Fatalf("%d untold resends, before the try mark stopped", res.UntoldResends)
			}
			stream.checkAcked(t, acked, res)
		})
	}
}

// A batch of several calls counts only once every call was taken. Here the
// stream refuses part of one call of each batch, on the batch's first try: the
// first call, or a later one. Checking the first call alone, or the last call
// alone, would count records that the stream refused, and the judge would blame
// the subject for them.
func TestKinesisAckABatchOfSeveralCallsCountsOnlyOnceEveryCallWasTaken(t *testing.T) {
	for name, first := range map[string]int64{"the first call refused in part": 0, "the second call refused in part": 500} {
		t.Run(name, func(t *testing.T) {
			stream := &fakeStream{refuse: func(_ int, records []types.PutRecordsRequestEntry) (int, error) {
				if lineSeq(records[0].Data)%1200 == first && bytes.Contains(records[0].Data, []byte(" TRY=1 ")) {
					return len(records) / 2, nil
				}
				return 0, nil
			}}
			useFakeStream(t, stream)
			t.Setenv("GENERATOR_HTTP_BATCH", "1200")
			t.Setenv("GENERATOR_RETRY_BACKOFF", "5ms")
			t.Setenv("GENERATOR_DRAIN_TIMEOUT", "5s")

			acked, res := runKinesisAck(t, 4000, 1, 80, 600*time.Millisecond)
			if acked < 1200 || res.Failures == 0 {
				t.Fatalf("%d lines acknowledged, %d failures: the test shows nothing", acked, res.Failures)
			}
			stream.checkAcked(t, acked, res)
		})
	}
}

// PutRecords takes at most 500 records in a call, so a batch of 1,200 lines goes
// in calls of 500, 500 and 200 records, and counts once every call was taken.
func TestKinesisAckPutsAtMost500RecordsInACall(t *testing.T) {
	stream := &fakeStream{}
	useFakeStream(t, stream)
	t.Setenv("GENERATOR_HTTP_BATCH", "1200")
	t.Setenv("GENERATOR_DRAIN_TIMEOUT", "5s")

	acked, res := runKinesisAck(t, 3000, 1, 80, 500*time.Millisecond)
	if acked < 1200 {
		t.Fatalf("%d lines acknowledged, fewer than one batch", acked)
	}
	for i, n := range stream.sizes {
		if want := []int{500, 500, 200}[i%3]; n != want {
			t.Fatalf("call %d put %d records, want %d: the calls were %v", i+1, n, want, stream.sizes)
		}
	}
	if int64(len(stream.records)) != acked || res.Failures != 0 {
		t.Fatalf("the stream holds %d records of %d acknowledged lines, with %d failures", len(stream.records), acked, res.Failures)
	}
}

// PutRecords takes at most 5 MiB in a call, partition keys included. Lines of
// 20,000 bytes fill that before 500 records, so a call holds fewer records then.
func TestKinesisAckPutsAtMost5MiBInACall(t *testing.T) {
	stream := &fakeStream{}
	useFakeStream(t, stream)
	t.Setenv("GENERATOR_HTTP_BATCH", "500")
	t.Setenv("GENERATOR_DRAIN_TIMEOUT", "5s")

	acked, res := runKinesisAck(t, 1000, 1, 20000, 500*time.Millisecond)
	if acked < 500 {
		t.Fatalf("%d lines acknowledged, fewer than one batch", acked)
	}
	for i, size := range stream.bytes {
		if size > 5242880 {
			t.Fatalf("call %d put %d bytes, more than the 5 MiB that PutRecords takes", i+1, size)
		}
	}
	if len(stream.sizes) < 2 {
		t.Fatalf("a batch of 10 MB went in %d calls", len(stream.sizes))
	}
	stream.checkAcked(t, acked, res)
}

// A Kinesis record holds at most 1 MiB, so kinesis_ack refuses a line size above
// that at the start. The stream would refuse every call, and the run would
// acknowledge nothing until its drain time-out.
func TestKinesisAckRefusesALineLargerThanARecord(t *testing.T) {
	useFakeStream(t, &fakeStream{})
	t.Setenv("GENERATOR_KINESIS_STREAM", "in")
	cfg := config{Mode: "kinesis_ack", Target: "http://localstack:4566", Rate: 10, Duration: 100 * time.Millisecond, LineSize: 2 << 20, Connections: 1}
	if _, _, err := runHTTPAck(cfg, &sendClock{}); err == nil || !strings.Contains(err.Error(), "more than a Kinesis record holds") {
		t.Fatalf("runHTTPAck with lines of 2 MiB answered %v", err)
	}
}

// The try mark stops at 63. A batch that the stream keeps taking in part reaches
// it, and from then on each put leaves records under TRY=63 that the next put
// puts again under TRY=63. The generator counts those lines in the summary
// (untold_resends), and the harness fails a run that has any.
func TestKinesisAckCountsTheLinesItMayPutTwiceUnderTheLastTry(t *testing.T) {
	stream := &fakeStream{refuse: func(_ int, records []types.PutRecordsRequestEntry) (int, error) {
		return len(records) / 2, nil
	}}
	useFakeStream(t, stream)
	t.Setenv("GENERATOR_HTTP_BATCH", "4")
	t.Setenv("GENERATOR_RETRY_BACKOFF", "1ms")
	t.Setenv("GENERATOR_DRAIN_TIMEOUT", "1s")

	acked, res := runKinesisAck(t, 100, 1, 80, 50*time.Millisecond)
	if acked != 0 {
		t.Fatalf("%d lines acknowledged by a stream that takes no call whole", acked)
	}
	if res.UntoldResends == 0 {
		t.Fatal("the summary counts no line that may be in the stream twice under TRY=63")
	}
	_, tries := stream.held(t)
	twice := 0
	for key, n := range tries {
		if strings.HasSuffix(key, "/63") && n > 1 {
			twice++
		}
	}
	if twice == 0 {
		t.Fatal("no line is in the stream twice under TRY=63, so the test shows nothing")
	}
}

// kinesisServer is a Kinesis service over HTTP, as the SDK's client talks to it.
// It stores the records of every PutRecords call it gets, and then answers as
// answer says: answer writes its own answer and reports true, or false for the
// normal answer.
type kinesisServer struct {
	mu       sync.Mutex
	requests int
	copies   map[string]int
	answer   func(request int, w http.ResponseWriter) bool
}

func (s *kinesisServer) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	body, _ := io.ReadAll(r.Body)
	var in struct {
		Records []struct{ Data, PartitionKey string }
	}
	_ = json.Unmarshal(body, &in)
	s.mu.Lock()
	s.requests++
	request := s.requests
	for _, record := range in.Records {
		s.copies[record.Data]++
	}
	s.mu.Unlock()
	if s.answer != nil && s.answer(request, w) {
		return
	}

	results := make([]map[string]string, 0, len(in.Records))
	for range in.Records {
		results = append(results, map[string]string{"SequenceNumber": "1", "ShardId": "shardId-000000000000"})
	}
	w.Header().Set("Content-Type", "application/x-amz-json-1.1")
	_ = json.NewEncoder(w).Encode(map[string]any{"FailedRecordCount": 0, "Records": results})
}

// putThroughServer puts a batch of two lines with the real client, into a server
// that answers as answer says, and answers the server and what putBatch answered.
func putThroughServer(t *testing.T, answer func(request int, w http.ResponseWriter) bool) (*kinesisServer, error) {
	t.Helper()

	t.Setenv("AWS_REGION", "us-east-1")
	t.Setenv("AWS_ACCESS_KEY_ID", "test")
	t.Setenv("AWS_SECRET_ACCESS_KEY", "test")
	server := &kinesisServer{copies: map[string]int{}, answer: answer}
	ts := httptest.NewServer(server)
	t.Cleanup(ts.Close)
	client, err := newKinesisClient(config{Target: ts.URL})
	if err != nil {
		t.Fatal(err)
	}
	body := []byte("CONN=0 SEQ=0 TS=1 TRY=1 aaaa\nCONN=0 SEQ=1 TS=1 TRY=1 bbbb")
	code, err := putBatch(client, "in", body, ackConfig{timeout: 5 * time.Second})
	if err == nil && code != 200 {
		t.Fatalf("putBatch answered %d without an error", code)
	}

	return server, err
}

// The SDK's client sends a call once. Its default would send it again after a 500
// answer, or after a connection that closed before the answer, with the same
// bytes, so with the same TRY: the stream would then hold the first call's
// records twice under one try, which the receivers count as the subject's
// repeat. Here the server stores the records and then fails the call. The call is
// made once, the stream holds each record once, and the batch counts as not
// taken, so the generator puts it again under the next try.
func TestKinesisAckTheClientSendsACallOnce(t *testing.T) {
	for name, answer := range map[string]func(request int, w http.ResponseWriter) bool{
		"a 500 answer": func(_ int, w http.ResponseWriter) bool {
			w.Header().Set("Content-Type", "application/x-amz-json-1.1")
			w.WriteHeader(http.StatusInternalServerError)
			_, _ = w.Write([]byte(`{"__type":"InternalFailure","message":"the stream failed"}`))
			return true
		},
		"a connection that closed": func(_ int, w http.ResponseWriter) bool {
			conn, _, err := w.(http.Hijacker).Hijack()
			if err == nil {
				_ = conn.Close()
			}
			return true
		},
	} {
		t.Run(name, func(t *testing.T) {
			server, err := putThroughServer(t, answer)
			if err == nil {
				t.Fatal("a call that failed counted as taken")
			}
			server.mu.Lock()
			defer server.mu.Unlock()
			if server.requests != 1 {
				t.Fatalf("the call was sent %d times", server.requests)
			}
			for data, n := range server.copies {
				if n != 1 {
					t.Fatalf("a record (%s) was stored %d times under one try", data, n)
				}
			}
		})
	}
}

// A call counts as taken only when its answer says so for every record. A result
// with an ErrorCode, or an answer with fewer results than records, is a refusal,
// also without a FailedRecordCount.
func TestKinesisAckAnAnswerThatDoesNotSayItTookEveryRecordIsARefusal(t *testing.T) {
	for name, body := range map[string]string{
		"an ErrorCode without FailedRecordCount": `{"Records":[{"ErrorCode":"ProvisionedThroughputExceededException","ErrorMessage":"the shard is over its rate"},{"SequenceNumber":"1","ShardId":"s"}]}`,
		"no results":                             `{}`,
		"fewer results than records":             `{"FailedRecordCount":0,"Records":[{"SequenceNumber":"1","ShardId":"s"}]}`,
	} {
		t.Run(name, func(t *testing.T) {
			_, err := putThroughServer(t, func(_ int, w http.ResponseWriter) bool {
				w.Header().Set("Content-Type", "application/x-amz-json-1.1")
				_, _ = w.Write([]byte(body))
				return true
			})
			if !errors.Is(err, errRecordsRefused) {
				t.Fatalf("putBatch answered %v for an answer that does not say it took every record", err)
			}
		})
	}
}
