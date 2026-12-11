package kago

import (
	"bytes"
	"crypto/tls"
	"errors"
	"fmt"
	"github.com/volnyx/kago/internal/codectest"
	"io"
	"testing"
	"time"

	"github.com/volnyx/kago/internal/kfake"
	"github.com/volnyx/kago/internal/wire"
)

// secureFake starts a fake cluster serving TLS (a certificate for 127.0.0.1
// from a throwaway CA) and requiring SASL, and returns a client TLS config
// that trusts it.
func secureFake(t *testing.T, cfg kfake.Config) (*kfake.Cluster, *tls.Config) {
	t.Helper()
	ca, err := kfake.NewCA()
	if err != nil {
		t.Fatal(err)
	}
	cert, err := ca.Issue(false, "127.0.0.1")
	if err != nil {
		t.Fatal(err)
	}
	cfg.TLS = &tls.Config{Certificates: []tls.Certificate{cert}}
	if cfg.Users == nil {
		cfg.Users = map[string]string{"kago": "s3cret"}
	}
	if cfg.Brokers == 0 {
		cfg.Brokers = 2
	}
	f, err := kfake.New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(f.Close)
	return f, &tls.Config{RootCAs: ca.Pool}
}

func TestTLSAndSASLEndToEnd(t *testing.T) {
	for name, mech := range map[string]SASL{
		"PLAIN":         Plain("kago", "s3cret"),
		"SCRAM-SHA-256": ScramSHA256("kago", "s3cret"),
		"SCRAM-SHA-512": ScramSHA512("kago", "s3cret"),
	} {
		t.Run(name, func(t *testing.T) {
			f, clientTLS := secureFake(t, kfake.Config{Topics: map[string]int32{"orders": 4}})
			n := produce(f, "orders", 4, 10)
			col := newCollector()
			cfg := fastConfig(f, "g", "orders")
			cfg.TLS, cfg.SASL = clientTLS, mech
			r := start(t, cfg, col)
			eventually(t, 10*time.Second, "all records over TLS + SASL", func() bool { return col.count() == n })
			if err := r.stop(t); err != nil {
				t.Fatal(err)
			}
			coverage(t, col, f, "orders", 4)
			if f.SASLAuths() < 3 { // bootstrap, a fetch broker, the coordinator at least
				t.Fatalf("only %d authentications", f.SASLAuths())
			}
		})
	}
}

func TestSASLFailuresStopRun(t *testing.T) {
	cases := map[string]struct {
		mech SASL
		want error
	}{
		"bad password":          {ScramSHA512("kago", "wrong"), ErrSASLAuthentication},
		"mechanism not enabled": {Plain("kago", "s3cret"), ErrSASLMechanism},
	}
	for name, c := range cases {
		t.Run(name, func(t *testing.T) {
			f, clientTLS := secureFake(t, kfake.Config{Topics: map[string]int32{"orders": 1}, Mechanisms: []string{"SCRAM-SHA-512"}})
			cfg := fastConfig(f, "g", "orders")
			cfg.TLS, cfg.SASL = clientTLS, c.mech
			err := start(t, cfg, newCollector()).wait(t, 10*time.Second)
			if !errors.Is(err, c.want) {
				t.Fatalf("want %v, got %v", c.want, err)
			}
		})
	}
}

func TestPlaintextClientAgainstTLSBrokerNeverConnects(t *testing.T) {
	f, _ := secureFake(t, kfake.Config{Topics: map[string]int32{"orders": 1}})
	cfg := fastConfig(f, "g", "orders")
	cfg.SASL = ScramSHA512("kago", "s3cret")
	cfg.MaxUnavailable = 500 * time.Millisecond
	if err := start(t, cfg, newCollector()).wait(t, 10*time.Second); !errors.Is(err, ErrUnavailable) {
		t.Fatalf("want ErrUnavailable, got %v", err)
	}
}

func TestConsumerReauthenticatesWithoutDisconnects(t *testing.T) {
	f, clientTLS := secureFake(t, kfake.Config{Topics: map[string]int32{"orders": 2}, SessionLifetime: 300 * time.Millisecond})
	col := newCollector()
	cfg := fastConfig(f, "g", "orders")
	cfg.TLS, cfg.SASL = clientTLS, ScramSHA512("kago", "s3cret")
	r := start(t, cfg, col)
	ev := watch(r)
	eventually(t, 10*time.Second, "joined", func() bool { return f.Stable("g", 1) })
	first := f.SASLAuths()
	total := 0
	for i := 0; i < 30; i++ {
		total += produce(f, "orders", 2, 1)
		time.Sleep(50 * time.Millisecond)
	}
	eventually(t, 10*time.Second, "all records", func() bool { return col.count() == total })
	if err := r.stop(t); err != nil {
		t.Fatal(err)
	}
	if f.ExpiredCloses() != 0 || ev.has(BrokerDown) || ev.has(CoordinatorLost) {
		t.Fatalf("expired closes %d, BrokerDown %v, CoordinatorLost %v: sessions must be renewed before they expire",
			f.ExpiredCloses(), ev.has(BrokerDown), ev.has(CoordinatorLost))
	}
	if f.SASLAuths() <= first+2 {
		t.Fatalf("authentications went from %d to %d in 1.5 s of 300 ms sessions: no re-authentication", first, f.SASLAuths())
	}
}

type identityCodec struct{}

func (identityCodec) NewReader(b []byte) (io.Reader, error) { return bytes.NewReader(b), nil }

func TestUndefinedCodecStopsRun(t *testing.T) {
	for _, id := range []int8{5, 6, 7} {
		f := newFake(t, 1, map[string]int32{"orders": 1})
		f.ProduceBatch("orders", 0, kfake.BatchOpts{Codec: id, Compress: func(b []byte) []byte { return b }}, kfake.Rec{Value: []byte("x")})
		err := start(t, fastConfig(f, "g", "orders"), newCollector()).wait(t, 10*time.Second)
		if !errors.Is(err, ErrUnsupportedCodec) {
			t.Fatalf("codec %d: want ErrUnsupportedCodec, got %v", id, err)
		}
	}
}

// Every Kafka codec decodes out of the box, mixed in one partition.
func TestEveryCodecConsumedWithoutSetup(t *testing.T) {
	f := newFake(t, 1, map[string]int32{"orders": 2})
	want := 0
	for round := 0; round < 3; round++ {
		for _, id := range codectest.All {
			var rs []kfake.Rec
			for j := 0; j < 50; j++ {
				rs = append(rs, kfake.Rec{Key: []byte(fmt.Sprint(id, "-", round, "-", j)), Value: bytes.Repeat([]byte("v"), 300)})
			}
			f.ProduceBatch("orders", int32(round%2), kfake.BatchOpts{Codec: id, Compress: codectest.Compressor(id)}, rs...)
			want += len(rs)
		}
		f.ProduceBatch("orders", 0, kfake.BatchOpts{Codec: CodecSnappy, Compress: codectest.SnappyRaw}, kfake.Rec{Value: []byte("raw snappy")})
		want++
	}
	col := newCollector()
	start(t, fastConfig(f, "g", "orders"), col)
	eventually(t, 10*time.Second, "every record in every codec", func() bool { return col.count() == want })
}

func TestRegisterCodecReplacesBuiltin(t *testing.T) {
	RegisterCodec(CodecSnappy, identityCodec{})
	t.Cleanup(func() { RegisterCodec(CodecSnappy, wire.BuiltinCodec(CodecSnappy)) })
	f := newFake(t, 1, map[string]int32{"orders": 1})
	f.ProduceBatch("orders", 0, kfake.BatchOpts{Codec: CodecSnappy, Compress: func(b []byte) []byte { return b }},
		kfake.Rec{Value: []byte("a")}, kfake.Rec{Value: []byte("b")})
	col := newCollector()
	start(t, fastConfig(f, "g", "orders"), col)
	eventually(t, 10*time.Second, "both records through the replaced codec", func() bool { return col.count() == 2 })
}
