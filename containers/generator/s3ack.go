package main

// s3_ack mode: the http_ack client, writing its lines as objects of an S3 bucket
// instead of posting them over HTTP, for the cases where a director reads that
// bucket, as from the notifications of its objects.
//
// Each line is the http_ack line, "CONN=<id> SEQ=<n> TS=<unix nanos> " with
// padding, and " TRY=<k>" with GENERATOR_MARK_TRIES. A worker writes each batch of
// GENERATOR_HTTP_BATCH lines as one object, and moves on to the next batch only
// once the bucket took the object. So the lines that a worker counts as
// acknowledged are SEQ 0 to acked-1 of its CONN id, as in http_ack, and the
// harness judges loss and repeats by them in the same way. A batch of a few lines
// makes small objects, as CloudTrail writes.
//
// Each try of a batch is an object of its own, with a key of its own:
// GENERATOR_S3_PREFIX, then the time of the try, the CONN id, the first SEQ of the
// batch and its try. The time and the SEQ have a fixed width, so the keys sort in
// the order they were written, and a reader that lists the bucket and goes on
// after the last key it read misses none. Each object ends with a newline, so a
// reader that ends a line only at a newline reads the last one too. A try that failed or timed out may still have written its
// object, and the bucket then notifies a reader of both objects. The receivers
// count the lines of the first one as resends, by their earlier try, not as
// repeats. A try under the key of the one before would replace that object, and a
// reader that got the first notification would read the new one twice, under one
// try.
//
// The SDK writes no object a second time by itself, for the same reason: its own
// try would use the same key and the same bytes, so the same TRY. The generator's
// own loop writes the batch again, under the next try.
//
// GENERATOR_HTTP_TIMEOUT bounds each write. The TRY mark stops at 63 (maxTryMark).
// A batch written again after that carries the mark that it carried before, so a
// write that failed but stored its object leaves those lines in the bucket twice
// under one try. The generator counts such lines (untold_resends in the summary),
// and the harness fails a run that has any.
//
// GENERATOR_TARGET is the endpoint of the bucket's service, LocalStack's or
// MinIO's in a case. GENERATOR_S3_BUCKET names the bucket, and must be set, as for
// the s3 mode. The region and the credentials come from the AWS environment, as
// the s3 mode's do.

import (
	"bytes"
	"context"
	"fmt"
	"os"
	"regexp"
	"strconv"
	"sync/atomic"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	awsconfig "github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/service/s3"
)

// s3UntoldResends counts the lines of this run that the bucket may hold twice
// under one try mark: the lines of an object at the last mark whose write
// failed, and may still have stored it (see above).
var s3UntoldResends atomic.Int64

// s3Putter is the one call of the S3 API that s3_ack makes. A test answers it in
// place of a bucket.
type s3Putter interface {
	PutObject(ctx context.Context, input *s3.PutObjectInput, optFns ...func(*s3.Options)) (*s3.PutObjectOutput, error)
}

// s3AckTargets is the one target of s3_ack: the bucket, as the summary and the
// progress lines name it.
func s3AckTargets(bucket string) []string {
	return []string{"s3:" + bucket}
}

// s3AckBucket is the bucket that s3_ack writes its objects to, or "" when the case
// names none, and s3AckPrefix the start of their keys.
func s3AckBucket() string { return os.Getenv("GENERATOR_S3_BUCKET") }
func s3AckPrefix() string { return getEnv("GENERATOR_S3_PREFIX", "in/") }

// newS3AckClient is the client of the bucket's service at cfg.Target. A test puts
// a client of its own in its place.
var newS3AckClient = func(cfg config) (s3Putter, error) {
	awscfg, err := awsconfig.LoadDefaultConfig(context.Background())
	if err != nil {
		return nil, fmt.Errorf("aws config: %w", err)
	}

	return s3.NewFromConfig(awscfg, func(o *s3.Options) {
		o.BaseEndpoint = aws.String(cfg.Target)
		// The emulator hostname has no per-bucket DNS, so path-style is required
		o.UsePathStyle = true
		// One attempt: the generator writes a batch again itself, under the
		// next try (see above)
		o.RetryMaxAttempts = 1
	}), nil
}

// putToS3 has each slot write its batches to the bucket in place of posting them,
// through client.
func putToS3(client s3Putter, bucket, prefix string, ac ackConfig, slots []*ackSlot) {
	for _, slot := range slots {
		slot.post = func(_, _ string, body []byte) (int, error) {
			return putObject(client, bucket, prefix, body, ac)
		}
	}
}

// ackLineTry is the try mark of an http_ack line.
var ackLineTry = regexp.MustCompile(` TRY=(\d+)`)

// putObject writes the lines of body as one object of the bucket, and answers 200
// once the bucket took it, as a post that was answered 2xx. It answers the error
// otherwise, which the generator does not count.
func putObject(client s3Putter, bucket, prefix string, body []byte, ac ackConfig) (int, error) {
	first := body
	if i := bytes.IndexByte(body, '\n'); i >= 0 {
		first = body[:i]
	}
	conn, try := "0", "0"
	var seq int64
	if m := ackLinePosition.FindSubmatch(first); m != nil {
		conn = string(m[1])
		seq, _ = strconv.ParseInt(string(m[2]), 10, 64)
	}
	if m := ackLineTry.FindSubmatch(first); m != nil {
		try = string(m[1])
	}
	key := fmt.Sprintf("%s%019d-%s-%012d-%s.log", prefix, time.Now().UnixNano(), conn, seq, try)
	if len(body) > 0 && body[len(body)-1] != '\n' {
		body = append(bytes.Clone(body), '\n')
	}

	ctx, cancel := context.WithTimeout(context.Background(), ac.timeout)
	defer cancel()
	if _, err := client.PutObject(ctx, &s3.PutObjectInput{
		Bucket:      aws.String(bucket),
		Key:         aws.String(key),
		Body:        bytes.NewReader(body),
		ContentType: aws.String("text/plain"),
	}); err != nil {
		// The write may have stored the object before it failed
		if bytes.Contains(first, lastTryMark) {
			s3UntoldResends.Add(int64(ackLines(body)))
		}

		return 0, fmt.Errorf("put object %s: %w", key, err)
	}

	return 200, nil
}

// ackLines is how many lines body holds.
func ackLines(body []byte) int {
	n := 0
	for _, line := range bytes.Split(body, []byte{'\n'}) {
		if len(line) > 0 {
			n++
		}
	}

	return n
}
