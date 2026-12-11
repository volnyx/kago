//go:build thirdparty

package main

import (
	"fmt"
	"os"
	"strings"
	"time"

	ckafka "github.com/confluentinc/confluent-kafka-go/v2/kafka"
)

func init() { produceGolden = runProduceGolden }

// GoldenRecord is record i of kago's golden batches: key "k007", value
// "golden record 007 lorem ipsum ...". internal/wire's golden test and the
// Java console producer lines use the same text.
func GoldenRecord(i int) (key, value string) {
	return fmt.Sprintf("k%03d", i), fmt.Sprintf("golden record %03d %s", i, strings.Repeat("lorem ipsum ", 15))
}

// runProduceGolden writes n golden records with librdkafka (confluent-kafka-go)
// in one codec, for kago's golden batch files:
//
//	bench produce-golden BROKERS TOPIC CODEC N
func runProduceGolden(args []string) error {
	if len(args) != 4 {
		return fmt.Errorf("usage: bench produce-golden BROKERS TOPIC CODEC N")
	}
	var n int
	fmt.Sscan(args[3], &n)
	p, err := ckafka.NewProducer(&ckafka.ConfigMap{
		"bootstrap.servers": args[0],
		"compression.codec": args[2],
		"linger.ms":         200,
		"acks":              "all",
		// The test broker advertises localhost, which librdkafka may try as
		// ::1 first; the broker listens on IPv4.
		"broker.address.family": "v4",
	})
	if err != nil {
		return err
	}
	defer p.Close()
	topic := args[1]
	// Per-message delivery reports: Flush counts unread reports on the
	// producer's own Events channel as outstanding.
	acks := make(chan ckafka.Event, n)
	for i := 0; i < n; i++ {
		k, v := GoldenRecord(i)
		if err := p.Produce(&ckafka.Message{
			TopicPartition: ckafka.TopicPartition{Topic: &topic, Partition: 0},
			Key:            []byte(k), Value: []byte(v),
		}, acks); err != nil {
			return err
		}
	}
	p.Flush(30_000)
	for i := 0; i < n; i++ {
		select {
		case e := <-acks:
			if m, ok := e.(*ckafka.Message); ok && m.TopicPartition.Error != nil {
				return m.TopicPartition.Error
			}
		case <-time.After(30 * time.Second):
			return fmt.Errorf("%d records not acknowledged", n-i)
		}
	}
	fmt.Fprintf(os.Stderr, "librdkafka %s: %d records, codec %s\n", ckafkaVersion(), n, args[2])
	return nil
}

func ckafkaVersion() string { _, s := ckafka.LibraryVersion(); return s }
