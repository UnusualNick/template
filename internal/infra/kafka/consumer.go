package kafka

import (
	"context"
	"errors"
	"fmt"

	"github.com/twmb/franz-go/pkg/kgo"
)

// NewClient creates a reusable broker connection. kgo reconnects automatically
// after transient broker failures; the caller owns the returned client's Close.
func NewClient(brokers []string, opts ...kgo.Opt) (*kgo.Client, error) {
	if len(brokers) == 0 {
		return nil, errors.New("kafka brokers not configured")
	}
	return kgo.NewClient(append([]kgo.Opt{kgo.SeedBrokers(brokers...)}, opts...)...)
}

// Reader deliberately disables automatic commits. BlockRebalanceOnPoll keeps
// assignments stable while the consumer commits the completed batch.
type Reader struct{ Client *kgo.Client }

func NewReader(brokers []string, topic, group string, opts ...kgo.Opt) (*Reader, error) {
	if topic == "" {
		topic = CommandsTopic
	}
	if group == "" {
		group = ConsumerGroup
	}
	base := []kgo.Opt{kgo.ConsumerGroup(group), kgo.ConsumeTopics(topic), kgo.DisableAutoCommit(), kgo.BlockRebalanceOnPoll()}
	client, err := NewClient(brokers, append(base, opts...)...)
	if err != nil {
		return nil, err
	}
	return &Reader{Client: client}, nil
}

func (r *Reader) Poll(ctx context.Context) ([]Record, error) {
	if r == nil || r.Client == nil {
		return nil, errors.New("kafka reader unavailable")
	}
	// Bound each rebalance-blocked batch; leftovers stay buffered in franz-go
	// until this batch is committed and AllowRebalance has been called.
	fetches := r.Client.PollRecords(ctx, 8)
	if ctx.Err() != nil {
		return nil, ctx.Err()
	}
	var records []Record
	fetches.EachPartition(func(partition kgo.FetchTopicPartition) {
		for _, item := range partition.Records {
			headers := make([]Header, 0, len(item.Headers))
			for _, h := range item.Headers {
				headers = append(headers, Header{Key: h.Key, Value: append([]byte(nil), h.Value...)})
			}
			records = append(records, Record{
				Topic: item.Topic, Partition: item.Partition, Offset: item.Offset,
				HighWatermark: partition.HighWatermark,
				Key:           append([]byte(nil), item.Key...), Value: append([]byte(nil), item.Value...), Headers: headers,
			})
		}
	})
	if errs := fetches.Errors(); len(errs) != 0 {
		return records, fmt.Errorf("poll kafka: %w", errs[0].Err)
	}
	return records, nil
}

// Commit commits one offset only after processing or successful DLQ publication.
// This conversion uses an offset (not the original message body): franz-go
// CommitRecords commits record.Offset + 1 for the corresponding partition.
func (r *Reader) Commit(ctx context.Context, record Record) error {
	if r == nil || r.Client == nil {
		return errors.New("kafka reader unavailable")
	}
	return r.Client.CommitRecords(ctx, &kgo.Record{Topic: record.Topic, Partition: record.Partition, Offset: record.Offset})
}

func (r *Reader) Release() {
	if r != nil && r.Client != nil {
		r.Client.AllowRebalance()
	}
}

func (r *Reader) Close() {
	if r != nil && r.Client != nil {
		r.Client.Close()
	}
}
