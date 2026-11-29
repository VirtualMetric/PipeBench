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
// PutRecords takes at most 500 records in a call, so a batch goes in calls of 500
// records at most. The stream can take some records of a call and refuse others,
// as when a shard is over its rate. A batch counts only when every record of
// every call was taken. Otherwise the whole batch is put again, with the next TRY
// when tries are marked. The records that the stream took the first time stay in
// it under the earlier try, which the receivers count as resends, not as repeats.
//
// GENERATOR_HTTP_TIMEOUT bounds each call. A call that times out may still have
// put its records, so its batch counts as not taken, and the records that the
// call put are resends once the batch is put again.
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

	"github.com/aws/aws-sdk-go-v2/aws"
	awsconfig "github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/service/kinesis"
	"github.com/aws/aws-sdk-go-v2/service/kinesis/types"
)

// putRecordsLimit is the most records that one PutRecords call takes.
const putRecordsLimit = 500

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

// errRecordsRefused is the error of a call that the stream took in part.
var errRecordsRefused = errors.New("the stream refused some records of the batch")

// putBatch puts the lines of body into the stream, one record each, in calls of
// putRecordsLimit records at most, and answers 200 once the stream took every one
// of them, as a post that was answered 2xx. It answers the first error otherwise,
// which the generator does not count.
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
		records = append(records, types.PutRecordsRequestEntry{Data: bytes.Clone(line), PartitionKey: aws.String(key)})
	}

	for from := 0; from < len(records); from += putRecordsLimit {
		to := min(from+putRecordsLimit, len(records))
		ctx, cancel := context.WithTimeout(context.Background(), ac.timeout)
		output, err := client.PutRecords(ctx, &kinesis.PutRecordsInput{StreamName: aws.String(stream), Records: records[from:to]})
		cancel()
		if err != nil {
			return 0, err
		}
		if failed := aws.ToInt32(output.FailedRecordCount); failed > 0 {
			return 0, fmt.Errorf("%w: %d of %d", errRecordsRefused, failed, to-from)
		}
	}

	return 200, nil
}
