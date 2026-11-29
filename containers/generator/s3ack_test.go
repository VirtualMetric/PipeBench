package main

import (
	"bytes"
	"context"
	"errors"
	"io"
	"regexp"
	"strconv"
	"sync"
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
	if res.UntoldResends == 0 {
		t.Fatal("the lines written twice under the last try mark were not counted")
	}
}
