// Package sasl implements the SASL mechanisms kago ships: PLAIN and
// SCRAM-SHA-256/512 (RFC 5802, RFC 7677). Clients satisfy kt.SASL; the SCRAM
// server side exists for the fake test cluster.
package sasl

import (
	"context"
	"errors"

	"github.com/volnyx/kago/internal/kt"
)

// Plain is SASL/PLAIN (RFC 4616): one token carrying the username and password
// in clear text, so it is only safe over TLS.
type Plain struct {
	User, Pass string
}

func (Plain) Mechanism() string { return "PLAIN" }

func (p Plain) Begin(context.Context) (kt.SASLSession, error) {
	return &plainSession{p: p}, nil
}

type plainSession struct {
	p    Plain
	sent bool
}

func (s *plainSession) Step([]byte) ([]byte, bool, error) {
	if s.sent {
		return nil, false, errors.New("sasl: PLAIN has a single step")
	}
	s.sent = true
	tok := make([]byte, 0, 2+len(s.p.User)+len(s.p.Pass))
	tok = append(tok, 0) // empty authorization identity
	tok = append(tok, s.p.User...)
	tok = append(tok, 0)
	tok = append(tok, s.p.Pass...)
	return tok, true, nil
}

// ParsePlain splits a PLAIN token into authorization ID, user and password.
func ParsePlain(tok []byte) (authz, user, pass string, err error) {
	var parts [3][]byte
	n := 0
	start := 0
	for i, b := range tok {
		if b == 0 {
			if n == 2 {
				return "", "", "", errors.New("sasl: malformed PLAIN token")
			}
			parts[n] = tok[start:i]
			n++
			start = i + 1
		}
	}
	if n != 2 {
		return "", "", "", errors.New("sasl: malformed PLAIN token")
	}
	parts[2] = tok[start:]
	return string(parts[0]), string(parts[1]), string(parts[2]), nil
}
