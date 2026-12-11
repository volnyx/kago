//go:build thirdparty

package main

import (
	"bytes"
	"context"
	"io"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/IBM/sarama"
	ckafka "github.com/confluentinc/confluent-kafka-go/v2/kafka"
	kgzip "github.com/klauspost/compress/gzip"
	gometrics "github.com/rcrowley/go-metrics"
	skafka "github.com/segmentio/kafka-go"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/volnyx/kago"
)

// Each client runs with its own defaults, changed only where needed to read
// a fresh group from the start of the topic with periodic auto-commit.
func init() {
	clients["franz"] = runFranz
	clients["sarama"] = runSarama
	clients["kafkago"] = runKafkaGo
	clients["confluent"] = runConfluent
	clients["kago-kp"] = runKagoKlauspost
}

// Fairness switches for the other clients, set per run with the
// label:client@ENV=1 syntax of run.sh:
//
//	FRANZ_GPP=1        franz-go's goroutine-per-partition pattern: each poll's
//	                   partitions are handled concurrently, then the next poll.
//	FRANZ_METRICS=1    what a franz-go user adds for kago's metrics: a batch
//	                   hook counting records and bytes (as kprom does), and
//	                   handler timing per record around the user's code.
//	SARAMA_NOMETRICS=1 Sarama's go-metrics registry off (it is on by default).
var (
	franzGPP        = os.Getenv("FRANZ_GPP") == "1"
	franzMetrics    = os.Getenv("FRANZ_METRICS") == "1"
	saramaNoMetrics = os.Getenv("SARAMA_NOMETRICS") == "1"
)

// franzHook is a kprom-like per-batch hook (atomic sums only, like the kago
// bench adapter).
type franzHook struct{ records, bytes, batches atomic.Int64 }

func (h *franzHook) OnFetchBatchRead(_ kgo.BrokerMetadata, _ string, _ int32, m kgo.FetchBatchMetrics) {
	h.batches.Add(1)
	h.records.Add(int64(m.NumRecords))
	h.bytes.Add(int64(m.UncompressedBytes))
}

// handlerTiming is the per-record histogram a user records around Handle.
var handlerTiming benchSum

func runFranz(ctx context.Context, o opts, c *counters) error {
	kopts := []kgo.Opt{
		kgo.SeedBrokers(o.brokers...),
		kgo.ConsumerGroup(o.group),
		kgo.ConsumeTopics(o.topic),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
	}
	if franzMetrics {
		kopts = append(kopts, kgo.WithHooks(&franzHook{}))
	}
	if franzGuarded == "marks" {
		kopts = append(kopts, kgo.AutoCommitMarks())
	}
	cl, err := kgo.NewClient(kopts...)
	if err != nil {
		return err
	}
	handle := func(r *kgo.Record) { c.add(r.Partition, len(r.Value)) }
	if franzMetrics {
		handle = func(r *kgo.Record) {
			t0 := time.Now()
			c.add(r.Partition, len(r.Value))
			handlerTiming.Record(time.Since(t0).Seconds(), nil)
		}
	}
	if franzGuarded != "" {
		handle = franzGuardedHandle(ctx, &cl, c)
	}
	var wg sync.WaitGroup
	for {
		fs := cl.PollFetches(ctx)
		if ctx.Err() != nil {
			return nil
		}
		if fs.IsClientClosed() {
			return nil
		}
		if !franzGPP {
			fs.EachRecord(handle)
			continue
		}
		fs.EachPartition(func(p kgo.FetchTopicPartition) {
			wg.Add(1)
			go func() {
				defer wg.Done()
				p.EachRecord(handle)
			}()
		})
		wg.Wait()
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
	if saramaNoMetrics {
		gometrics.UseNilMetrics = true
	}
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

// kpGzip is a kago Codec backed by klauspost/compress, registered through the
// public kago.RegisterCodec: what an application can do today to get the
// faster inflate that franz-go, Sarama and kafka-go use.
type kpGzip struct{}

func (kpGzip) NewReader(src []byte) (io.Reader, error) {
	return kgzip.NewReader(bytes.NewReader(src))
}

// runKagoKlauspost is kago on its defaults with klauspost gzip registered.
func runKagoKlauspost(ctx context.Context, o opts, c *counters) error {
	kago.RegisterCodec(kago.CodecGzip, kpGzip{})
	return runKago(ctx, o, c)
}
