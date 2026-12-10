//go:build thirdparty

package main

import (
	"context"
	"strings"

	"github.com/IBM/sarama"
	ckafka "github.com/confluentinc/confluent-kafka-go/v2/kafka"
	skafka "github.com/segmentio/kafka-go"
	"github.com/twmb/franz-go/pkg/kgo"
)

// Each client runs with its own defaults, changed only where needed to read
// a fresh group from the start of the topic with periodic auto-commit.
func init() {
	clients["franz"] = runFranz
	clients["sarama"] = runSarama
	clients["kafkago"] = runKafkaGo
	clients["confluent"] = runConfluent
}

func runFranz(ctx context.Context, o opts, c *counters) error {
	cl, err := kgo.NewClient(
		kgo.SeedBrokers(o.brokers...),
		kgo.ConsumerGroup(o.group),
		kgo.ConsumeTopics(o.topic),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
	)
	if err != nil {
		return err
	}
	for {
		fs := cl.PollFetches(ctx)
		if ctx.Err() != nil {
			return nil
		}
		if fs.IsClientClosed() {
			return nil
		}
		fs.EachRecord(func(r *kgo.Record) { c.add(r.Partition, len(r.Value)) })
	}
}

type saramaHandler struct{ c *counters }

func (saramaHandler) Setup(sarama.ConsumerGroupSession) error   { return nil }
func (saramaHandler) Cleanup(sarama.ConsumerGroupSession) error { return nil }
func (h saramaHandler) ConsumeClaim(s sarama.ConsumerGroupSession, claim sarama.ConsumerGroupClaim) error {
	for m := range claim.Messages() {
		h.c.add(m.Partition, len(m.Value))
		s.MarkMessage(m, "")
	}
	return nil
}

func runSarama(ctx context.Context, o opts, c *counters) error {
	cfg := sarama.NewConfig()
	cfg.Version = sarama.V2_8_0_0
	cfg.Consumer.Offsets.Initial = sarama.OffsetOldest
	g, err := sarama.NewConsumerGroup(o.brokers, o.group, cfg)
	if err != nil {
		return err
	}
	for ctx.Err() == nil {
		if err := g.Consume(ctx, []string{o.topic}, saramaHandler{c}); err != nil {
			return err
		}
	}
	return nil
}

func runKafkaGo(ctx context.Context, o opts, c *counters) error {
	r := skafka.NewReader(skafka.ReaderConfig{
		Brokers:        o.brokers,
		GroupID:        o.group,
		Topic:          o.topic,
		StartOffset:    skafka.FirstOffset,
		CommitInterval: 5_000_000_000, // 5 s, asynchronous commits
	})
	for {
		m, err := r.ReadMessage(ctx)
		if err != nil {
			if ctx.Err() != nil {
				return nil
			}
			return err
		}
		c.add(int32(m.Partition), len(m.Value))
	}
}

func runConfluent(ctx context.Context, o opts, c *counters) error {
	cons, err := ckafka.NewConsumer(&ckafka.ConfigMap{
		"bootstrap.servers": strings.Join(o.brokers, ","),
		"group.id":          o.group,
		"auto.offset.reset": "earliest",
	})
	if err != nil {
		return err
	}
	if err := cons.SubscribeTopics([]string{o.topic}, nil); err != nil {
		return err
	}
	for ctx.Err() == nil {
		switch e := cons.Poll(100).(type) {
		case *ckafka.Message:
			if e.TopicPartition.Error == nil {
				c.add(e.TopicPartition.Partition, len(e.Value))
			}
		case ckafka.Error:
			if e.IsFatal() {
				return e
			}
		}
	}
	return nil
}
