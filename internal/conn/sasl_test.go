package conn

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/volnyx/kago/internal/kfake"
	"github.com/volnyx/kago/internal/kt"
	"github.com/volnyx/kago/internal/sasl"
	"github.com/volnyx/kago/internal/wire"
)

func saslFake(t *testing.T, cfg kfake.Config) *kfake.Cluster {
	t.Helper()
	cfg.Brokers = 1
	cfg.Topics = map[string]int32{"t": 1}
	if cfg.Users == nil {
		cfg.Users = map[string]string{"kago": "s3cret"}
	}
	f, err := kfake.New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(f.Close)
	return f
}

func metadata(c *Conn) error {
	return c.Do(context.Background(), &wire.MetadataRequest{Topics: []string{"t"}}, &wire.MetadataResponse{})
}

func TestSASLMechanismsAuthenticate(t *testing.T) {
	f := saslFake(t, kfake.Config{})
	for _, m := range []kt.SASL{sasl.Plain{User: "kago", Pass: "s3cret"}, sasl.ScramSHA256("kago", "s3cret"), sasl.ScramSHA512("kago", "s3cret")} {
		c, err := Dial(context.Background(), f.Addrs()[0], Options{RequestTimeout: 2 * time.Second, SASL: m})
		if err != nil {
			t.Fatalf("%s: %v", m.Mechanism(), err)
		}
		if err := metadata(c); err != nil {
			t.Fatalf("%s: request after authentication: %v", m.Mechanism(), err)
		}
		c.Close()
	}
	if got := f.SASLAuths(); got != 3 {
		t.Fatalf("authentications = %d, want 3", got)
	}
}

func TestSASLFailuresAreFatal(t *testing.T) {
	f := saslFake(t, kfake.Config{Mechanisms: []string{"SCRAM-SHA-512"}})
	cases := map[string]struct {
		mech kt.SASL
		code wire.ErrorCode
	}{
		"bad password":          {sasl.ScramSHA512("kago", "wrong"), wire.SaslAuthenticationFailed},
		"unknown user":          {sasl.ScramSHA512("nobody", "s3cret"), wire.SaslAuthenticationFailed},
		"mechanism not enabled": {sasl.Plain{User: "kago", Pass: "s3cret"}, wire.UnsupportedSaslMechanism},
	}
	for name, c := range cases {
		_, err := Dial(context.Background(), f.Addrs()[0], Options{RequestTimeout: 2 * time.Second, SASL: c.mech})
		var fe *kt.Error
		if !errors.As(err, &fe) || wire.ErrorCode(fe.Code) != c.code {
			t.Errorf("%s: want fatal %v, got %v", name, c.code, err)
		}
	}
}

func TestUnauthenticatedRequestIsDisconnected(t *testing.T) {
	f := saslFake(t, kfake.Config{})
	c, err := Dial(context.Background(), f.Addrs()[0], Options{RequestTimeout: 2 * time.Second})
	if err != nil {
		t.Fatal(err) // ApiVersions is allowed before authentication
	}
	defer c.Close()
	if err := metadata(c); !errors.Is(err, ErrConnClosed) {
		t.Fatalf("want the broker to disconnect, got %v", err)
	}
}

func TestReauthenticatesBeforeSessionExpires(t *testing.T) {
	f := saslFake(t, kfake.Config{SessionLifetime: 200 * time.Millisecond})
	c, err := Dial(context.Background(), f.Addrs()[0], Options{RequestTimeout: 2 * time.Second, SASL: sasl.ScramSHA512("kago", "s3cret")})
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) {
		if err := metadata(c); err != nil {
			t.Fatalf("request failed during re-authentication: %v", err)
		}
		time.Sleep(15 * time.Millisecond)
	}
	if c.Reauths() < 3 || f.ExpiredCloses() != 0 || !c.Alive() {
		t.Fatalf("reauths %d, expired closes %d, alive %v; want >= 3, 0, true", c.Reauths(), f.ExpiredCloses(), c.Alive())
	}
}

func TestExpiredSessionIsDisconnectedWithoutReauth(t *testing.T) {
	f := saslFake(t, kfake.Config{SessionLifetime: 100 * time.Millisecond})
	c, err := Dial(context.Background(), f.Addrs()[0], Options{RequestTimeout: 2 * time.Second, SASL: sasl.Plain{User: "kago", Pass: "s3cret"}})
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	time.Sleep(150 * time.Millisecond)
	// Bypass the re-authentication gate to prove the fake broker enforces expiry.
	err = c.do(context.Background(), &wire.MetadataRequest{Topics: []string{"t"}}, &wire.MetadataResponse{}, 0)
	if !errors.Is(err, ErrConnClosed) || f.ExpiredCloses() != 1 {
		t.Fatalf("err %v, expired closes %d", err, f.ExpiredCloses())
	}
}

func TestReauthFailureClosesConnAndIsFatal(t *testing.T) {
	users := map[string]string{"kago": "s3cret"}
	f := saslFake(t, kfake.Config{Users: users, SessionLifetime: 100 * time.Millisecond})
	c, err := Dial(context.Background(), f.Addrs()[0], Options{RequestTimeout: 2 * time.Second, SASL: &flipSASL{good: sasl.Plain{User: "kago", Pass: "s3cret"}}})
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	time.Sleep(120 * time.Millisecond)
	err = metadata(c)
	var fe *kt.Error
	if !errors.As(err, &fe) || wire.ErrorCode(fe.Code) != wire.SaslAuthenticationFailed || c.Alive() {
		t.Fatalf("want fatal SASL_AUTHENTICATION_FAILED and a closed conn, got %v (alive %v)", err, c.Alive())
	}
}

// flipSASL authenticates correctly once, then with a wrong password (a
// credential rotated away underneath a long-lived connection).
type flipSASL struct {
	good  sasl.Plain
	calls int
}

func (f *flipSASL) Mechanism() string { return "PLAIN" }
func (f *flipSASL) Begin(ctx context.Context) (kt.SASLSession, error) {
	f.calls++
	if f.calls > 1 {
		return sasl.Plain{User: f.good.User, Pass: "rotated"}.Begin(ctx)
	}
	return f.good.Begin(ctx)
}
