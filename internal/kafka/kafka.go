package kafka

import (
	"apexanalytic/internal/config"
	"apexanalytic/internal/ingest"
	"context"
	"crypto/tls"
	"errors"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/sasl/plain"
	"os"
	"time"
)

func New(c config.Config, consumer bool) (*kgo.Client, error) {
	opts := []kgo.Opt{kgo.SeedBrokers(c.Brokers...), kgo.RequiredAcks(kgo.AllISRAcks()), kgo.ProducerBatchMaxBytes(1 << 20), kgo.MaxBufferedBytes(16 << 20), kgo.MaxBufferedRecords(4096), kgo.RecordDeliveryTimeout(15 * time.Second), kgo.ProduceRequestTimeout(5 * time.Second)}
	if os.Getenv("KAFKA_TLS") == "true" {
		opts = append(opts, kgo.DialTLSConfig(&tls.Config{MinVersion: tls.VersionTLS12}))
	}
	if u := os.Getenv("KAFKA_USER"); u != "" {
		if os.Getenv("KAFKA_TLS") != "true" {
			return nil, errors.New("Kafka SASL requires TLS")
		}
		opts = append(opts, kgo.SASL(plain.Auth{User: u, Pass: os.Getenv("KAFKA_PASSWORD")}.AsMechanism()))
	}
	if consumer {
		opts = append(opts, kgo.ConsumerGroup(c.Group), kgo.ConsumeTopics(c.ConsumerTopics...), kgo.DisableAutoCommit(), kgo.BlockRebalanceOnPoll(), kgo.RebalanceTimeout(60*time.Second), kgo.MaxConcurrentFetches(1), kgo.FetchMaxBytes(8<<20), kgo.FetchMaxPartitionBytes(1<<20), kgo.FetchMaxWait(250*time.Millisecond))
	}
	return kgo.NewClient(opts...)
}

type Producer interface {
	Produce(context.Context, *kgo.Record, func(*kgo.Record, error))
}
type Publisher struct{ Client Producer }

func (p Publisher) Publish(ctx context.Context, topic string, key, value []byte) error {
	return p.PublishBatch(ctx, []ingest.Publication{{Topic: topic, Key: key, Value: value}})
}
func (p Publisher) PublishBatch(ctx context.Context, items []ingest.Publication) error {
	if len(items) > 256 {
		return errors.New("publication exceeds batch bound")
	}
	window, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	// Idempotent client delivery timeouts can be deferred while a broker's
	// response is uncertain. Never use ProduceSync as the HTTP deadline owner.
	// Callbacks belong to the bounded client until completion/Close; their
	// buffered channel cannot block even after the requesting handler returns.
	results := make(chan error, len(items))
	for _, item := range items {
		p.Client.Produce(window, &kgo.Record{Topic: item.Topic, Key: item.Key, Value: item.Value}, func(_ *kgo.Record, err error) { results <- err })
	}
	var first error
	for range items {
		select {
		case err := <-results:
			if first == nil {
				first = err
			}
		case <-window.Done():
			return window.Err()
		}
	}
	return first
}
