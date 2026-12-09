package conn

import (
	"context"
	"crypto/tls"
	"errors"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/volnyx/kago/internal/kfake"
	"github.com/volnyx/kago/internal/wire"
)

// tlsBroker serves TLS on a local listener and answers ApiVersions, which is
// all a handshake needs. It records the SNI name of every client hello.
type tlsBroker struct {
	addr string
	mu   sync.Mutex
	sni  []string
}

func (b *tlsBroker) names() []string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return append([]string(nil), b.sni...)
}

func startTLSBroker(t *testing.T, cfg *tls.Config) *tlsBroker {
	t.Helper()
	b := &tlsBroker{}
	cfg = cfg.Clone()
	inner := cfg.GetConfigForClient
	cfg.GetConfigForClient = func(hi *tls.ClientHelloInfo) (*tls.Config, error) {
		b.mu.Lock()
		b.sni = append(b.sni, hi.ServerName)
		b.mu.Unlock()
		if inner != nil {
			return inner(hi)
		}
		return nil, nil
	}
	ln, err := tls.Listen("tcp", "127.0.0.1:0", cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { ln.Close() })
	b.addr = ln.Addr().String()
	go func() {
		for {
			nc, err := ln.Accept()
			if err != nil {
				return
			}
			go func() {
				defer nc.Close()
				f := &fakeBroker{nc: nc}
				for {
					h, err := f.next()
					if err != nil {
						return
					}
					var apis []wire.ApiVersionRange
					for k, v := range wire.Pins {
						apis = append(apis, wire.ApiVersionRange{Key: k, Min: 0, Max: v})
					}
					f.reply(h.CorrID, &wire.ApiVersionsResponse{APIs: apis})
				}
			}()
		}
	}()
	return b
}

// dialAs dials the broker while pretending to dial host (any name resolves to it).
func dialAs(b *tlsBroker, host string, clientTLS *tls.Config) (*Conn, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	return Dial(ctx, net.JoinHostPort(host, "9093"), Options{
		RequestTimeout: 2 * time.Second, TLS: clientTLS,
		Dial: func(ctx context.Context, network, _ string) (net.Conn, error) {
			var d net.Dialer
			return d.DialContext(ctx, network, b.addr)
		},
	})
}

func TestTLSServerNameIsSetPerBroker(t *testing.T) {
	ca, err := kfake.NewCA()
	if err != nil {
		t.Fatal(err)
	}
	certs := map[string]tls.Certificate{}
	for _, h := range []string{"broker-a.kafka", "broker-b.kafka"} {
		if certs[h], err = ca.Issue(false, h); err != nil {
			t.Fatal(err)
		}
	}
	b := startTLSBroker(t, &tls.Config{GetCertificate: func(hi *tls.ClientHelloInfo) (*tls.Certificate, error) {
		c, ok := certs[hi.ServerName]
		if !ok {
			return nil, errors.New("no certificate for " + hi.ServerName)
		}
		return &c, nil
	}})
	client := &tls.Config{RootCAs: ca.Pool} // no ServerName: kago fills it per broker
	for _, h := range []string{"broker-a.kafka", "broker-b.kafka"} {
		c, err := dialAs(b, h, client)
		if err != nil {
			t.Fatalf("dial %s: %v", h, err)
		}
		c.Close()
	}
	if got := b.names(); len(got) != 2 || got[0] != "broker-a.kafka" || got[1] != "broker-b.kafka" {
		t.Fatalf("SNI per dial = %v", got)
	}
	if client.ServerName != "" {
		t.Fatal("the caller's tls.Config was modified")
	}
}

func TestTLSWrongCertificateFailsDial(t *testing.T) {
	ca, _ := kfake.NewCA()
	onlyA, _ := ca.Issue(false, "broker-a.kafka")
	b := startTLSBroker(t, &tls.Config{Certificates: []tls.Certificate{onlyA}})
	if _, err := dialAs(b, "broker-b.kafka", &tls.Config{RootCAs: ca.Pool}); !errors.Is(err, ErrConnClosed) {
		t.Fatalf("a certificate for another host must fail the dial, got %v", err)
	}
	other, _ := kfake.NewCA()
	if _, err := dialAs(b, "broker-a.kafka", &tls.Config{RootCAs: other.Pool}); err == nil {
		t.Fatal("an untrusted CA must fail the dial")
	}
}

func TestTLSClientCertificates(t *testing.T) {
	ca, _ := kfake.NewCA()
	srv, _ := ca.Issue(false, "broker-a.kafka")
	b := startTLSBroker(t, &tls.Config{Certificates: []tls.Certificate{srv}, ClientAuth: tls.RequireAndVerifyClientCert, ClientCAs: ca.Pool})
	if c, err := dialAs(b, "broker-a.kafka", &tls.Config{RootCAs: ca.Pool}); err == nil {
		// TLS 1.3 reports a rejected client certificate on the first read.
		if err = c.Do(context.Background(), &wire.ApiVersionsRequest{}, &wire.ApiVersionsResponse{}); err == nil {
			t.Fatal("a missing client certificate must fail")
		}
		c.Close()
	}
	cli, _ := ca.Issue(true, "kago-client")
	c, err := dialAs(b, "broker-a.kafka", &tls.Config{RootCAs: ca.Pool, Certificates: []tls.Certificate{cli}})
	if err != nil {
		t.Fatalf("with a client certificate: %v", err)
	}
	c.Close()
}
