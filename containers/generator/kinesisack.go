package main

// kinesis_ack mode: the http_ack client, putting its lines into a Kinesis stream
// instead of posting them over HTTP, for the cases where a director reads that
// stream.
//
// Each line is the http_ack line, "CONN=<id> SEQ=<n> TS=<unix nanos> " with
// padding, and " TRY=<k>" with GENERATOR_MARK_TRIES. Each line is one Kinesis
// record. A worker puts its lines in batches of GENERATOR_HTTP_BATCH, and moves on
// to the next batch only once the stream took every record of the batch. So the
// lines that a worker counts as acknowledged are SEQ 0 to acked-1 of its CONN id,
// as in http_ack, and the harness judges loss and repeats by them in the same way.
//
// PutRecords takes at most 500 records and 5 MiB in a call, partition keys
// included, and a record holds at most 1 MiB. So a batch goes in calls of 500
// records and 5 MiB at most, and a line size above what a record holds is refused
// at the start. The stream can take some records of a call and refuse others, as
// when a shard is over its rate. A batch counts only when every record of every
// call was taken. Otherwise the whole batch is put again, with the next TRY when
// tries are marked. The records that the stream took the first time stay in it
// under the earlier try, which the receivers count as resends, not as repeats.
//
// A call counts as taken only when its answer says so for every record: no
// FailedRecordCount, no record with an ErrorCode, and one result for each record.
//
// The SDK sends no call a second time by itself. Its default would send a call
// again after a 500 answer or a connection that closed, with the same bytes, so
// with the same TRY. A stream that kept the first call's records would then hold
// them twice under one try, which the receivers count as the subject's repeat.
// The generator's own loop puts the batch again, under the next try.
//
// GENERATOR_HTTP_TIMEOUT bounds each call. A call that times out may still have
// put its records, so its batch counts as not taken, and the records that the
// call put are resends once the batch is put again.
//
// The TRY mark stops at 63 (maxTryMark). A batch put again after that carries the
// mark that it carried before, so the records that a call put before it was
// refused can be in the stream twice under one try. The generator counts the
// lines that may be in the stream twice that way (untold_resends in the summary),
// and the harness fails a run that has any.
//
// GENERATOR_TARGET is the endpoint of the stream's service, LocalStack's in a
// case. GENERATOR_KINESIS_STREAM names the stream. The region and the credentials
// come from the AWS environment, as the s3 mode's do. Each record's partition key
// is its CONN id and SEQ, so the records spread over every shard.

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"regexp"
	"strconv"
	"sync/atomic"

	"github.com/aws/aws-sdk-go-v2/aws"
	awsconfig "github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/service/kinesis"
	"github.com/aws/aws-sdk-go-v2/service/kinesis/types"
)

// The limits of PutRecords: the most records and bytes of one call, and the most
// bytes of one record. A record's bytes are its data and its partition key.
const (
	putRecordsLimit      = 500
	putRecordsBytesLimit = 5 << 20
	kinesisRecordLimit   = 1 << 20
)

// kinesisLineSizeLimit is the largest GENERATOR_LINE_SIZE that kinesis_ack takes:
// what a record holds, less the room of its partition key, which Kinesis allows
// up to 256 bytes.
const kinesisLineSizeLimit = kinesisRecordLimit - 256

// kinesisUntoldResends counts the lines of this run that the stream may hold
// twice under one try mark: lines of a batch at the last mark that a call put
// before the batch counted as not taken (see above).
var kinesisUntoldResends atomic.Int64

// kinesisPutter is the one call of the Kinesis API that kinesis_ack makes. A test
// answers it in place of a stream.
type kinesisPutter interface {
	PutRecords(ctx context.Context, input *kinesis.PutRecordsInput, optFns ...func(*kinesis.Options)) (*kinesis.PutRecordsOutput, error)
}

// kinesisAckTargets is the one target of kinesis_ack: the stream, as the summary
// and the progress lines name it.
func kinesisAckTargets(stream string) []string {
	return []string{"kinesis:" + stream}
}

// kinesisStream is the stream that kinesis_ack puts its lines into.
func kinesisStream() string {
	return getEnv("GENERATOR_KINESIS_STREAM", "bench")
}

// newKinesisClient is the client of the stream's service at cfg.Target. A test
// puts a client of its own in its place.
var newKinesisClient = func(cfg config) (kinesisPutter, error) {
	awscfg, err := awsconfig.LoadDefaultConfig(context.Background())
	if err != nil {
		return nil, fmt.Errorf("aws config: %w", err)
	}

	return kinesis.NewFromConfig(awscfg, func(o *kinesis.Options) {
		o.BaseEndpoint = aws.String(cfg.Target)
		// One attempt: the generator puts a batch again itself, under the next
		// try (see above)
		o.RetryMaxAttempts = 1
	}), nil
}

// putToKinesis has each slot put its batches into the stream in place of posting
// them, through client.
func putToKinesis(client kinesisPutter, stream string, ac ackConfig, slots []*ackSlot) {
	for _, slot := range slots {
		slot.post = func(_, _ string, body []byte) (int, error) {
			return putBatch(client, stream, body, ac)
		}
	}
}

// ackLinePosition is the CONN id and SEQ of an http_ack line, which name its
// record's partition key.
var ackLinePosition = regexp.MustCompile(`^CONN=(\d+) SEQ=(\d+) `)

// errRecordsRefused is the error of a call that the stream took in part, or
// whose answer does not say that it took every record.
var errRecordsRefused = errors.New("the stream refused some records of the batch")

// lastTryMark is how the lines of a batch at the last try mark carry it.
var lastTryMark = []byte(" TRY=" + strconv.Itoa(maxTryMark) + " ")

// putBatch puts the lines of body into the stream, one record each, in calls of
// putRecordsLimit records and putRecordsBytesLimit bytes at most, and answers 200
// once the stream took every one of them, as a post that was answered 2xx. It
// answers the first error otherwise, which the generator does not count.
func putBatch(client kinesisPutter, stream string, body []byte, ac ackConfig) (int, error) {
	var records []types.PutRecordsRequestEntry
	for _, line := range bytes.Split(body, []byte{'\n'}) {
		if len(line) == 0 {
			continue
		}
		key := "bench"
		if m := ackLinePosition.FindSubmatch(line); m != nil {
			key = string(m[1]) + "-" + string(m[2])
		}
		if len(line)+len(key) > kinesisRecordLimit {
			return 0, fmt.Errorf("a line of %d bytes is more than a Kinesis record holds", len(line))
		}
		records = append(records, types.PutRecordsRequestEntry{Data: bytes.Clone(line), PartitionKey: aws.String(key)})
	}

	// The lines that the stream took from the calls before, which a batch at the
	// last try mark can then hold twice under one try
	taken := 0
	refused := func(n int, err error) (int, error) {
		if len(records) > 0 && bytes.Contains(records[0].Data, lastTryMark) {
			kinesisUntoldResends.Add(int64(taken + n))
		}

		return 0, err
	}
	for from := 0; from < len(records); {
		to, size := from, 0
		for to < len(records) && to-from < putRecordsLimit {
			one := len(records[to].Data) + len(aws.ToString(records[to].PartitionKey))
			if to > from && size+one > putRecordsBytesLimit {
				break
			}
			size += one
			to++
		}

		ctx, cancel := context.WithTimeout(context.Background(), ac.timeout)
		output, err := client.PutRecords(ctx, &kinesis.PutRecordsInput{StreamName: aws.String(stream), Records: records[from:to]})
		cancel()
		if err != nil {
			// The call may have put its records before it failed
			return refused(to-from, err)
		}
		if len(output.Records) != to-from {
			return refused(to-from, fmt.Errorf("%w: the answer has %d results for %d records", errRecordsRefused, len(output.Records), to-from))
		}
		failed := 0
		for _, result := range output.Records {
			if result.ErrorCode != nil {
				failed++
			}
		}
		if failed > 0 || aws.ToInt32(output.FailedRecordCount) > 0 {
			return refused(to-from-failed, fmt.Errorf("%w: %d of %d", errRecordsRefused, max(failed, int(aws.ToInt32(output.FailedRecordCount))), to-from))
		}
		taken += to - from
		from = to
	}

	return 200, nil
}
