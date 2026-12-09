package sasl

import (
	"context"
	"crypto/hmac"
	"crypto/pbkdf2"
	"crypto/rand"
	"crypto/sha256"
	"crypto/sha512"
	"encoding/base64"
	"errors"
	"fmt"
	"hash"
	"strconv"
	"strings"

	"github.com/volnyx/kago/internal/kt"
)

// MinIterations is the lowest PBKDF2 iteration count kago accepts from a
// server, the same floor as Kafka's own client; a lower count from a
// tampered or misconfigured server would weaken the stored password.
const MinIterations = 4096

// Scram is a SCRAM client (RFC 5802) for SCRAM-SHA-256 or SCRAM-SHA-512.
type Scram struct {
	mech  string
	hash  func() hash.Hash
	user  string
	pass  string
	nonce func() (string, error) // tests inject a fixed nonce
}

// ScramSHA256 returns a SCRAM-SHA-256 client.
func ScramSHA256(user, pass string) *Scram {
	return &Scram{mech: "SCRAM-SHA-256", hash: sha256.New, user: user, pass: pass, nonce: randomNonce}
}

// ScramSHA512 returns a SCRAM-SHA-512 client.
func ScramSHA512(user, pass string) *Scram {
	return &Scram{mech: "SCRAM-SHA-512", hash: sha512.New, user: user, pass: pass, nonce: randomNonce}
}

// WithNonce returns a copy that uses a fixed client nonce (RFC test vectors).
func (s *Scram) WithNonce(n string) *Scram {
	c := *s
	c.nonce = func() (string, error) { return n, nil }
	return &c
}

func (s *Scram) Mechanism() string { return s.mech }

func (s *Scram) Begin(context.Context) (kt.SASLSession, error) {
	return &scramClient{s: s}, nil
}

func randomNonce() (string, error) {
	b := make([]byte, 24)
	if _, err := rand.Read(b); err != nil {
		return "", err
	}
	return base64.RawURLEncoding.EncodeToString(b), nil
}

// escapeName applies RFC 5802's saslname escaping.
func escapeName(s string) string {
	return strings.NewReplacer("=", "=3D", ",", "=2C").Replace(s)
}

func unescapeName(s string) (string, error) {
	var b strings.Builder
	for i := 0; i < len(s); i++ {
		if s[i] != '=' {
			b.WriteByte(s[i])
			continue
		}
		switch {
		case strings.HasPrefix(s[i:], "=3D"):
			b.WriteByte('=')
		case strings.HasPrefix(s[i:], "=2C"):
			b.WriteByte(',')
		default:
			return "", errors.New("sasl: bad escape in username")
		}
		i += 2
	}
	return b.String(), nil
}

// attrs parses "k=v,k=v". Values may contain '='; keys are single letters.
func attrs(msg string) (map[byte]string, error) {
	out := map[byte]string{}
	for _, part := range strings.Split(msg, ",") {
		if len(part) < 2 || part[1] != '=' {
			return nil, fmt.Errorf("sasl: malformed SCRAM attribute %q", part)
		}
		out[part[0]] = part[2:]
	}
	return out, nil
}

func hmacSum(h func() hash.Hash, key []byte, msg string) []byte {
	m := hmac.New(h, key)
	m.Write([]byte(msg))
	return m.Sum(nil)
}

func hashSum(h func() hash.Hash, b []byte) []byte {
	x := h()
	x.Write(b)
	return x.Sum(nil)
}

// Keys derives the SCRAM keys for a password.
func Keys(h func() hash.Hash, pass string, salt []byte, iters int) (clientKey, storedKey, serverKey []byte, err error) {
	salted, err := pbkdf2.Key(h, pass, salt, iters, h().Size())
	if err != nil {
		return nil, nil, nil, err
	}
	clientKey = hmacSum(h, salted, "Client Key")
	return clientKey, hashSum(h, clientKey), hmacSum(h, salted, "Server Key"), nil
}

type scramClient struct {
	s           *Scram
	state       int
	nonce       string
	bare        string // client-first-message-bare
	expectedSig []byte
}

const gs2Header = "n,," // no channel binding, no authzid

func (c *scramClient) Step(challenge []byte) ([]byte, bool, error) {
	switch c.state {
	case 0:
		n, err := c.s.nonce()
		if err != nil {
			return nil, false, err
		}
		c.nonce = n
		c.bare = "n=" + escapeName(c.s.user) + ",r=" + n
		c.state = 1
		return []byte(gs2Header + c.bare), false, nil
	case 1:
		serverFirst := string(challenge)
		a, err := attrs(serverFirst)
		if err != nil {
			return nil, false, err
		}
		if _, ok := a['m']; ok {
			return nil, false, errors.New("sasl: server requires an unsupported SCRAM extension")
		}
		nonce, saltB64, iterStr := a['r'], a['s'], a['i']
		if !strings.HasPrefix(nonce, c.nonce) || len(nonce) == len(c.nonce) {
			return nil, false, errors.New("sasl: server nonce does not extend the client nonce")
		}
		salt, err := base64.StdEncoding.DecodeString(saltB64)
		if err != nil || len(salt) == 0 {
			return nil, false, errors.New("sasl: bad SCRAM salt")
		}
		iters, err := strconv.Atoi(iterStr)
		if err != nil || iters < MinIterations {
			return nil, false, fmt.Errorf("sasl: SCRAM iteration count %q below %d", iterStr, MinIterations)
		}
		clientKey, storedKey, serverKey, err := Keys(c.s.hash, c.s.pass, salt, iters)
		if err != nil {
			return nil, false, err
		}
		withoutProof := "c=" + base64.StdEncoding.EncodeToString([]byte(gs2Header)) + ",r=" + nonce
		authMsg := c.bare + "," + serverFirst + "," + withoutProof
		sig := hmacSum(c.s.hash, storedKey, authMsg)
		proof := make([]byte, len(clientKey))
		for i := range proof {
			proof[i] = clientKey[i] ^ sig[i]
		}
		c.expectedSig = hmacSum(c.s.hash, serverKey, authMsg)
		c.state = 2
		return []byte(withoutProof + ",p=" + base64.StdEncoding.EncodeToString(proof)), false, nil
	case 2:
		a, err := attrs(string(challenge))
		if err != nil {
			return nil, false, err
		}
		if e, ok := a['e']; ok {
			return nil, false, fmt.Errorf("sasl: server rejected SCRAM authentication: %s", e)
		}
		v, err := base64.StdEncoding.DecodeString(a['v'])
		if err != nil || !hmac.Equal(v, c.expectedSig) {
			return nil, false, errors.New("sasl: SCRAM server signature mismatch")
		}
		c.state = 3
		return nil, true, nil
	}
	return nil, false, errors.New("sasl: SCRAM exchange already finished")
}
