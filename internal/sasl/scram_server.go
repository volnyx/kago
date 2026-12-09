package sasl

import (
	"crypto/hmac"
	"crypto/sha256"
	"crypto/sha512"
	"encoding/base64"
	"errors"
	"hash"
	"strconv"
	"strings"
)

// Credential is what a SCRAM server stores for one user.
type Credential struct {
	Salt      []byte
	Iters     int
	StoredKey []byte
	ServerKey []byte
}

// HashFor returns the hash of a SCRAM mechanism name, or nil.
func HashFor(mech string) func() hash.Hash {
	switch mech {
	case "SCRAM-SHA-256":
		return sha256.New
	case "SCRAM-SHA-512":
		return sha512.New
	}
	return nil
}

// NewCredential derives a stored credential from a password.
func NewCredential(mech, pass string, salt []byte, iters int) (Credential, error) {
	h := HashFor(mech)
	if h == nil {
		return Credential{}, errors.New("sasl: unknown SCRAM mechanism " + mech)
	}
	_, stored, server, err := Keys(h, pass, salt, iters)
	return Credential{Salt: salt, Iters: iters, StoredKey: stored, ServerKey: server}, err
}

// ErrAuth is returned by ScramServer for a failed authentication.
var ErrAuth = errors.New("sasl: authentication failed")

// ScramServer is the server side of one SCRAM exchange (for the fake cluster).
type ScramServer struct {
	Hash   func() hash.Hash
	Lookup func(user string) (Credential, bool)
	Nonce  func() (string, error)

	state       int
	nonce       string
	clientBare  string
	serverFirst string
	cred        Credential
}

// Step consumes one client message and returns the server's reply.
func (s *ScramServer) Step(msg []byte) (reply []byte, done bool, err error) {
	switch s.state {
	case 0:
		m := string(msg)
		if !strings.HasPrefix(m, gs2Header) {
			return nil, false, errors.New("sasl: unsupported GS2 header")
		}
		s.clientBare = m[len(gs2Header):]
		a, err := attrs(s.clientBare)
		if err != nil {
			return nil, false, err
		}
		user, err := unescapeName(a['n'])
		if err != nil {
			return nil, false, err
		}
		cred, ok := s.Lookup(user)
		if !ok || a['r'] == "" {
			return nil, false, ErrAuth
		}
		sn := "server-nonce"
		if s.Nonce != nil {
			if sn, err = s.Nonce(); err != nil {
				return nil, false, err
			}
		} else if sn, err = randomNonce(); err != nil {
			return nil, false, err
		}
		s.cred = cred
		s.nonce = a['r'] + sn
		s.serverFirst = "r=" + s.nonce + ",s=" + base64.StdEncoding.EncodeToString(cred.Salt) + ",i=" + strconv.Itoa(cred.Iters)
		s.state = 1
		return []byte(s.serverFirst), false, nil
	case 1:
		m := string(msg)
		i := strings.LastIndex(m, ",p=")
		if i < 0 {
			return nil, false, ErrAuth
		}
		withoutProof := m[:i]
		a, err := attrs(m)
		if err != nil {
			return nil, false, err
		}
		if a['c'] != base64.StdEncoding.EncodeToString([]byte(gs2Header)) || a['r'] != s.nonce {
			return nil, false, ErrAuth
		}
		proof, err := base64.StdEncoding.DecodeString(a['p'])
		if err != nil || len(proof) != s.Hash().Size() {
			return nil, false, ErrAuth
		}
		authMsg := s.clientBare + "," + s.serverFirst + "," + withoutProof
		sig := hmacSum(s.Hash, s.cred.StoredKey, authMsg)
		clientKey := make([]byte, len(proof))
		for i := range proof {
			clientKey[i] = proof[i] ^ sig[i]
		}
		if !hmac.Equal(hashSum(s.Hash, clientKey), s.cred.StoredKey) {
			return nil, false, ErrAuth
		}
		s.state = 2
		return []byte("v=" + base64.StdEncoding.EncodeToString(hmacSum(s.Hash, s.cred.ServerKey, authMsg))), true, nil
	}
	return nil, false, errors.New("sasl: SCRAM exchange already finished")
}
