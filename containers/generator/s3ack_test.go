package main

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
)

// fakeBucket is an S3 bucket in memory. It keeps the objects that PutObject took,
// by key, and refuses the writes that refuse says. A refused write that stores
// says so stores its object before it fails, as a write that timed out can.
type fakeBucket struct {
	mu      sync.Mutex
	objects map[string][]byte
	order   []string
	puts    []string
	calls   int
	refuse  func(call int, body []byte) (stores bool, err error)
}

func (f *fakeBucket) PutObject(_ context.Context, input *s3.PutObjectInput, _ ...func(*s3.Options)) (*s3.PutObjectOutput, error) {
	body, err := io.ReadAll(input.Body)
	if err != nil {
		return nil, err
	}

	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls++
	key := aws.ToString(input.Key)
	f.puts = append(f.puts, key)
	store := func() {
		if f.objects == nil {
			f.objects = map[string][]byte{}
		}
		if _, ok := f.objects[key]; !ok {
			f.order = append(f.order, key)
		}
		f.objects[key] = body
	}
	if f.refuse != nil {
		if stores, err := f.refuse(f.calls, body); err != nil {
			if stores {
				store()
			}
			return nil, err
		}
	}
	store()

	return &s3.PutObjectOutput{}, nil
}

// lineTry is the TRY of an ack line, or -1.
func lineTry(line []byte) int {
	m := regexp.MustCompile(` TRY=(\d+)`).FindSubmatch(line)
	if m == nil {
		return -1
	}
	try, _ := strconv.Atoi(string(m[1]))

	return try
}

// held answers how many times each line, by CONN id and SEQ, is in the bucket,
// and how many times under each try, by CONN id, SEQ and TRY.
func (f *fakeBucket) held(t *testing.T) (lines, tries map[string]int) {
	t.Helper()

	f.mu.Lock()
	defer f.mu.Unlock()
	lines, tries = map[string]int{}, map[string]int{}
	for _, key := range f.order {
		for _, line := range bytes.Split(f.objects[key], []byte{'\n'}) {
			if len(line) == 0 {
				continue
			}
			m := ackLinePosition.FindSubmatch(line)
			if m == nil {
				t.Fatalf("a line of object %s is not an ack line: %q", key, line)
			}
			k := string(m[1]) + "/" + string(m[2])
			lines[k]++
			tries[k+"/"+strconv.Itoa(lineTry(line))]++
		}
	}

	return lines, tries
}

// checkAcked fails the test unless every acknowledged line is in the bucket, and
// no line is in it twice under one try.
func (f *fakeBucket) checkAcked(t *testing.T, acked int64, res *ackResult) {
	t.Helper()

	lines, tries := f.held(t)
	for key, n := range tries {
		if n > 1 {
			t.Errorf("line and try %s is in the bucket %d times", key, n)
		}
	}
	var counted int64
	for conn, n := range res.AckedPerConn {
		counted += n
		for seq := range n {
			if lines[conn+"/"+strconv.FormatInt(seq, 10)] == 0 {
				t.Errorf("acknowledged line %s/%d is not in the bucket", conn, seq)
			}
		}
	}
	if counted != acked {
		t.Fatalf("the summary counts %d acknowledged lines, the run %d", counted, acked)
	}
}

// useFakeBucket has s3_ack write its objects to bucket.
func useFakeBucket(t *testing.T, bucket *fakeBucket) {
	t.Helper()

	previous := newS3AckClient
	newS3AckClient = func(config) (s3Putter, error) { return bucket, nil }
	t.Cleanup(func() { newS3AckClient = previous })
}

// runS3Ack runs s3_ack into the bucket "in" for duration, at rate lines a second
// for each of conns workers, with lines of lineSize bytes.
func runS3Ack(t *testing.T, rate, conns, lineSize int, duration time.Duration) (int64, *ackResult) {
	t.Helper()

	t.Setenv("GENERATOR_S3_BUCKET", "in")
	t.Setenv("GENERATOR_MARK_TRIES", "true")
	cfg := config{
		Mode: "s3_ack", Target: "http://localstack:4566",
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

// s3_ack writes each batch of http_ack lines as one object, and counts a line
// once the bucket took its object. Each CONN id's acknowledged lines are then
// exactly SEQ 0 to acked-1, each in the bucket once, so the harness can judge a
// subject that reads the bucket as it judges one that takes http_ack posts.
func TestS3AckWritesEachBatchAsOneObject(t *testing.T) {
	bucket := &fakeBucket{}
	useFakeBucket(t, bucket)
	t.Setenv("GENERATOR_HTTP_BATCH", "4")
	t.Setenv("GENERATOR_DRAIN_TIMEOUT", "5s")

	acked, res := runS3Ack(t, 400, 2, 64, 300*time.Millisecond)
	if acked == 0 || res.LinesAcked != acked {
		t.Fatalf("acked %d, summary %+v", acked, res)
	}
	if len(res.Targets) != 1 || res.Targets[0] != "s3:in" {
		t.Fatalf("targets = %v, want the bucket", res.Targets)
	}
	if res.LinesUnacked != 0 || res.Failures != 0 || res.UntoldResends != 0 {
		t.Fatalf("unacknowledged %d, failures %d, untold resends %d", res.LinesUnacked, res.Failures, res.UntoldResends)
	}

	lines, tries := bucket.held(t)
	var held int64
	for _, key := range bucket.order {
		if !bytes.HasSuffix(bucket.objects[key], []byte{'\n'}) {
			t.Errorf("object %s does not end with a newline, so a reader that ends a line at one loses its last line", key)
		}
		n := int64(ackLines(bucket.objects[key]))
		if n > 4 {
			t.Errorf("object %s holds %d lines, more than a batch", key, n)
		}
		held += n
	}
	if held != acked {
		t.Fatalf("the bucket holds %d lines, want the %d acknowledged ones", held, acked)
	}
	for conn, n := range res.AckedPerConn {
		for seq := range n {
			key := conn + "/" + strconv.FormatInt(seq, 10)
			if lines[key] != 1 || tries[key+"/1"] != 1 {
				t.Errorf("line %s is in the bucket %d times, want once under TRY=1", key, lines[key])
			}
		}
	}
}

// A batch whose object the bucket did not take is not counted: the generator
// writes it again under the next try, as an object of another key, and counts it
// once the bucket took it. A write that failed can still have stored its object,
// whose lines then stay in the bucket under the earlier try, which the receivers
// count as resends. Under the key of the try before, the new object would have
// replaced that one, and a reader notified of both would read the new one twice,
// under one try.
func TestS3AckABatchThatTheBucketDidNotTakeGoesAgainUnderANewKey(t *testing.T) {
	bucket := &fakeBucket{refuse: func(call int, _ []byte) (bool, error) {
		if call%3 == 0 {
			return call%2 == 0, errors.New("the bucket does not answer")
		}
		return false, nil
	}}
	useFakeBucket(t, bucket)
	t.Setenv("GENERATOR_HTTP_BATCH", "4")
	t.Setenv("GENERATOR_RETRY_BACKOFF", "5ms")
	t.Setenv("GENERATOR_DRAIN_TIMEOUT", "2s")

	acked, res := runS3Ack(t, 200, 1, 64, 300*time.Millisecond)
	if res.Failures == 0 {
		t.Fatal("no batch failed, so the test shows nothing")
	}
	if res.UntoldResends != 0 {
		t.Fatalf("%d untold resends, before the try mark stopped", res.UntoldResends)
	}
	bucket.checkAcked(t, acked, res)

	_, tries := bucket.held(t)
	resent := false
	for key := range tries {
		if key[len(key)-2:] == "/1" {
			continue
		}
		resent = true
	}
	if !resent {
		t.Fatal("no line is in the bucket under a later try, so the test shows nothing")
	}
	seen := map[string]bool{}
	for _, key := range bucket.puts {
		if seen[key] {
			t.Fatalf("two writes used the key %s: the second replaced the object of the first", key)
		}
		seen[key] = true
	}
}

// Once a batch's try mark stopped at maxTryMark, a write that failed but stored
// its object leaves its lines in the bucket twice under one try. The generator
// counts them as untold resends, and the harness fails such a run, as the
// receivers would count those copies as the subject's repeats.
func TestS3AckCountsTheLinesItMayHaveWrittenTwiceUnderOneTry(t *testing.T) {
	// Every try before the last mark fails and stores its object, and so does
	// the first try at the last mark. The bucket's lock guards failedAtLast
	failedAtLast := false
	bucket := &fakeBucket{refuse: func(_ int, body []byte) (bool, error) {
		if lineTry(body) < maxTryMark {
			return true, errors.New("the bucket does not answer")
		}
		if !failedAtLast {
			failedAtLast = true
			return true, errors.New("the bucket does not answer")
		}
		return false, nil
	}}
	useFakeBucket(t, bucket)
	t.Setenv("GENERATOR_HTTP_BATCH", "4")
	t.Setenv("GENERATOR_RETRY_BACKOFF", "1ms")
	t.Setenv("GENERATOR_DRAIN_TIMEOUT", "5s")

	_, res := runS3Ack(t, 40, 1, 64, 100*time.Millisecond)
	if res.UntoldResends != 4 {
		t.Fatalf("%d untold resends, want the 4 lines of the batch written twice under the last try mark", res.UntoldResends)
	}
}

// s3ackEnv is the AWS environment of the generator in a case, for a test that
// builds the real client.
func s3ackEnv(t *testing.T) {
	t.Helper()

	t.Setenv("AWS_ACCESS_KEY_ID", "test")
	t.Setenv("AWS_SECRET_ACCESS_KEY", "test")
	t.Setenv("AWS_REGION", "us-east-1")
	t.Setenv("AWS_EC2_METADATA_DISABLED", "true")
}

// s3ackBody is a batch of two marked lines.
var s3ackBody = []byte("CONN=0 SEQ=0 TS=1 TRY=1 xxxx\nCONN=0 SEQ=1 TS=1 TRY=1 xxxx")

// The real client makes one attempt for each write, also when the environment
// asks for more. The SDK's own retry would write the same key and the same bytes,
// so the same TRY: the bucket would then notify a reader of one object several
// times, and the receivers would count its lines as the subject's repeats. The
// test is the audit's of #104.
func TestS3AckMakesOneAttemptForEachWrite(t *testing.T) {
	for _, env := range []map[string]string{{}, {"AWS_MAX_ATTEMPTS": "5"}, {"AWS_RETRY_MODE": "adaptive", "AWS_MAX_ATTEMPTS": "7"}} {
		s3ackEnv(t)
		for k, v := range env {
			t.Setenv(k, v)
		}
		var requests atomic.Int64
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			_, _ = io.Copy(io.Discard, r.Body)
			requests.Add(1)
			w.WriteHeader(http.StatusServiceUnavailable)
			_, _ = w.Write([]byte(`<?xml version="1.0"?><Error><Code>SlowDown</Code><Message>Please reduce your request rate.</Message></Error>`))
		}))
		client, err := newS3AckClient(config{Target: server.URL})
		if err != nil {
			t.Fatal(err)
		}
		_, err = putObject(client, "in", "in/", s3ackBody, ackConfig{timeout: 5 * time.Second})
		server.Close()
		if err == nil {
			t.Fatalf("env %v: a write that the bucket refused counted", env)
		}
		if requests.Load() != 1 {
			t.Errorf("env %v: %d requests for one write, want 1", env, requests.Load())
		}
	}
}

// A write that the bucket does not answer ends at GENERATOR_HTTP_TIMEOUT, and does
// not count, also when the bucket stores its object later. Without the time-out,
// a write that hangs held its worker until the run's hard stop.
func TestS3AckAWriteEndsAtItsTimeOut(t *testing.T) {
	s3ackEnv(t)
	var requests atomic.Int64
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		requests.Add(1)
		time.Sleep(800 * time.Millisecond)
		w.WriteHeader(http.StatusOK)
	}))
	defer server.Close()
	client, err := newS3AckClient(config{Target: server.URL})
	if err != nil {
		t.Fatal(err)
	}

	start := time.Now()
	_, err = putObject(client, "in", "in/", s3ackBody, ackConfig{timeout: 200 * time.Millisecond})
	took := time.Since(start)
	if err == nil {
		t.Fatal("a write that timed out counted")
	}
	if took > 600*time.Millisecond {
		t.Fatalf("the write took %s, past its time-out of 200ms", took)
	}
	time.Sleep(time.Second)
	if requests.Load() != 1 {
		t.Fatalf("%d requests for one write, want 1", requests.Load())
	}
}

// The generator waits for the bucket's endpoint before it starts, as for the
// other cloud modes.
func TestS3AckWaitsForTheBucketsEndpoint(t *testing.T) {
	target, ok := readinessTarget(config{Mode: "s3_ack", Target: "http://localstack:4566"})
	if !ok || target != "localstack:4566" {
		t.Fatalf("readinessTarget = %q, %v, want the endpoint localstack:4566", target, ok)
	}
}

// A case must name the bucket, as for the s3 mode. A default bucket that the case
// does not declare would make every write fail.
func TestS3AckNeedsItsBucket(t *testing.T) {
	bucket := &fakeBucket{}
	useFakeBucket(t, bucket)
	t.Setenv("GENERATOR_S3_BUCKET", "")
	cfg := config{Mode: "s3_ack", Target: "http://localstack:4566", Rate: 10, Duration: 50 * time.Millisecond, LineSize: 64, Connections: 1}

	_, _, err := runHTTPAck(cfg, &sendClock{})
	if err == nil || !strings.Contains(err.Error(), "GENERATOR_S3_BUCKET") {
		t.Fatalf("runHTTPAck without a bucket answered %v, want an error that names GENERATOR_S3_BUCKET", err)
	}
	if bucket.calls != 0 {
		t.Fatalf("%d writes without a bucket", bucket.calls)
	}
}

// The keys of a worker's objects sort in the order they were written, also past
// SEQ 9, 99 and so on, so a reader that lists the bucket and goes on after the
// last key it read misses none.
func TestS3AckKeysSortInTheOrderTheyWereWritten(t *testing.T) {
	bucket := &fakeBucket{}
	useFakeBucket(t, bucket)
	t.Setenv("GENERATOR_HTTP_BATCH", "1")
	t.Setenv("GENERATOR_DRAIN_TIMEOUT", "5s")

	runS3Ack(t, 400, 1, 64, 300*time.Millisecond)
	if len(bucket.puts) < 20 {
		t.Fatalf("%d writes, so the test shows nothing", len(bucket.puts))
	}
	sorted := slices.Clone(bucket.puts)
	slices.Sort(sorted)
	if !slices.Equal(sorted, bucket.puts) {
		t.Fatalf("the keys do not sort in the order they were written: %v", bucket.puts[:20])
	}
}
