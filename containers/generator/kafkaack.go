package main

// kafka_ack mode: the http_ack client, producing to a Kafka topic instead of
// posting over HTTP, for the cases where a director reads that topic.
//
// Each line is the http_ack line, "CONN=<id> SEQ=<n> TS=<unix nanos> " with
// padding, and " TRY=<k>" with GENERATOR_MARK_TRIES. Each line is one Kafka
// record. A worker produces its lines in batches of GENERATOR_HTTP_BATCH, and
// moves on to the next batch only once the broker acknowledged every record of
// the batch. So the lines a worker counts as acknowledged are SEQ 0 to acked-1
// of its CONN id, as in http_ack, and the harness judges loss and repeats by
// them in the same way. A batch that failed is produced again, with the next TRY
// when tries are marked.
//
// GENERATOR_HTTP_TIMEOUT bounds a produce only until franz-go sends its records.
// A batch already on its way is waited for past it, until the broker answers or
// franz-go's own request timeout ends it, about 20 seconds by default. That keeps
// the generator from producing a batch again that the broker may store: a later
// try is then the only copy in the topic.
//
// The idempotent producer can still make a copy under one try in one case: a
// broker that lost the producer's state, as one that was killed or replaced, has
// franz-go take a new producer ID and send its batches on their way again. A
// case that kills or replaces brokers therefore can't judge max_repeats 0 on the
// topic. Nor can it judge min_repeats, as those copies count as the subject's
// repeats and could meet the floor: validation refuses min_repeats with kafka_ack
// when a step kills, stops, restarts or replaces the subject's nodes that the
// generator produces to.
//
// GENERATOR_TARGET holds the seed brokers, and GENERATOR_KAFKA_TOPIC the topic.
// The producer is idempotent with acks from all in-sync replicas, as in kafka
// mode, so the generator itself writes no record twice within one produce.

import (
	"bytes"
	"context"
	"fmt"

	"github.com/twmb/franz-go/pkg/kgo"
)

// kafkaAckTargets is the one target of kafka_ack: the topic, as the summary and
// the progress lines name it.
func kafkaAckTargets(cfg config) []string {
	return []string{"kafka:" + cfg.KafkaTopic}
}

// produceToKafka gives each slot a producer of its own, and has it produce its
// batches to the topic in place of posting them. It returns what closes the
// producers.
func produceToKafka(cfg config, ac ackConfig, slots []*ackSlot) (func(), error) {
	clients := make([]*kgo.Client, 0, len(slots))
	closeClients := func() {
		for _, client := range clients {
			client.Close()
		}
	}
	for _, slot := range slots {
		client, err := newKafkaClient(cfg)
		if err != nil {
			closeClients()
			return nil, fmt.Errorf("kafka_ack: %w", err)
		}
		clients = append(clients, client)
		slot.post = func(_, _ string, body []byte) (int, error) {
			return produceBatch(client, cfg.KafkaTopic, body, ac)
		}
	}

	return closeClients, nil
}

// produceBatch produces the lines of body, one record each, and waits until the
// broker acknowledged all of them. GENERATOR_HTTP_TIMEOUT ends the wait for the
// records that were not sent yet (see above). It answers 200 once the broker
// acknowledged them, as a post that was answered 2xx, and the first error
// otherwise, which the generator does not count.
func produceBatch(client *kgo.Client, topic string, body []byte, ac ackConfig) (int, error) {
	lines := bytes.Split(body, []byte{'\n'})
	records := make([]*kgo.Record, 0, len(lines))
	for _, line := range lines {
		if len(line) == 0 {
			continue
		}
		records = append(records, &kgo.Record{Topic: topic, Value: bytes.Clone(line)})
	}

	ctx, cancel := context.WithTimeout(context.Background(), ac.timeout)
	defer cancel()
	if err := client.ProduceSync(ctx, records...).FirstErr(); err != nil {
		return 0, err
	}

	return 200, nil
}
