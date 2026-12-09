package sasl

import (
	"context"
	"crypto/sha1"
	"encoding/base64"
	"errors"
	"strings"
	"testing"
)

// rfcVector is one SCRAM example exchange from an RFC.
type rfcVector struct {
	name                                               string
	client                                             *Scram
	clientNonce, serverNonce, salt                     string
	clientFirst, serverFirst, clientFinal, serverFinal string
}

var vectors = []rfcVector{
	{
		name:        "RFC 5802 (SCRAM-SHA-1)",
		client:      &Scram{mech: "SCRAM-SHA-1", hash: sha1.New, user: "user", pass: "pencil"},
		clientNonce: "fyko+d2lbbFgONRv9qkxdawL", serverNonce: "3rfcNHYJY1ZVvWVs7j", salt: "QSXCR+Q6sek8bf92",
		clientFirst: "n,,n=user,r=fyko+d2lbbFgONRv9qkxdawL",
		serverFirst: "r=fyko+d2lbbFgONRv9qkxdawL3rfcNHYJY1ZVvWVs7j,s=QSXCR+Q6sek8bf92,i=4096",
		clientFinal: "c=biws,r=fyko+d2lbbFgONRv9qkxdawL3rfcNHYJY1ZVvWVs7j,p=v0X8v3Bz2T0CJGbJQyF0X+HI4Ts=",
		serverFinal: "v=rmF9pqV8S7suAoZWja4dJRkFsKQ=",
	},
	{
		name:        "RFC 7677 (SCRAM-SHA-256)",
		client:      ScramSHA256("user", "pencil"),
		clientNonce: "rOprNGfwEbeRWgbNEkqO", serverNonce: "%hvYDpWUa2RaTCAfuxFIlj)hNlF$k0", salt: "W22ZaJ0SNY7soEsUEjb6gQ==",
		clientFirst: "n,,n=user,r=rOprNGfwEbeRWgbNEkqO",
		serverFirst: "r=rOprNGfwEbeRWgbNEkqO%hvYDpWUa2RaTCAfuxFIlj)hNlF$k0,s=W22ZaJ0SNY7soEsUEjb6gQ==,i=4096",
		clientFinal: "c=biws,r=rOprNGfwEbeRWgbNEkqO%hvYDpWUa2RaTCAfuxFIlj)hNlF$k0,p=dHzbZapWIk4jUhN+Ute9ytag9zjfMHgsqmmiz7AndVQ=",
		serverFinal: "v=6rriTRBi23WpRR/wtup+mMhUZUn/dB5nLTJRsjl95G4=",
	},
}

func TestScramClientRFCVectors(t *testing.T) {
	for _, v := range vectors {
		t.Run(v.name, func(t *testing.T) {
			sess, _ := v.client.WithNonce(v.clientNonce).Begin(context.Background())
			tok, done, err := sess.Step(nil)
			if err != nil || done || string(tok) != v.clientFirst {
				t.Fatalf("client-first = %q, %v, %v", tok, done, err)
			}
			tok, done, err = sess.Step([]byte(v.serverFirst))
			if err != nil || done || string(tok) != v.clientFinal {
				t.Fatalf("client-final = %q, %v, %v; want %q", tok, done, err, v.clientFinal)
			}
			tok, done, err = sess.Step([]byte(v.serverFinal))
			if err != nil || !done || tok != nil {
				t.Fatalf("server-final: %q, %v, %v", tok, done, err)
			}
		})
	}
}

func TestScramServerRFCVectors(t *testing.T) {
	for _, v := range vectors {
		t.Run(v.name, func(t *testing.T) {
			salt, _ := base64.StdEncoding.DecodeString(v.salt)
			_, stored, server, err := Keys(v.client.hash, "pencil", salt, 4096)
			if err != nil {
				t.Fatal(err)
			}
			srv := &ScramServer{Hash: v.client.hash,
				Lookup: func(u string) (Credential, bool) {
					return Credential{Salt: salt, Iters: 4096, StoredKey: stored, ServerKey: server}, u == "user"
				},
				Nonce: func() (string, error) { return v.serverNonce, nil }}
			reply, _, err := srv.Step([]byte(v.clientFirst))
			if err != nil || string(reply) != v.serverFirst {
				t.Fatalf("server-first = %q, %v", reply, err)
			}
			reply, done, err := srv.Step([]byte(v.clientFinal))
			if err != nil || !done || string(reply) != v.serverFinal {
				t.Fatalf("server-final = %q, %v, %v", reply, done, err)
			}
		})
	}
}

// exchange runs a client against a server and returns the client's result.
func exchange(t *testing.T, client *Scram, mech, serverPass string) error {
	t.Helper()
	cred, err := NewCredential(mech, serverPass, []byte("salty-salt"), 4096)
	if err != nil {
		t.Fatal(err)
	}
	srv := &ScramServer{Hash: HashFor(mech), Lookup: func(u string) (Credential, bool) { return cred, u == "a=b,c" }}
	sess, _ := client.Begin(context.Background())
	var challenge []byte
	for i := 0; i < 4; i++ {
		tok, done, err := sess.Step(challenge)
		if err != nil {
			return err
		}
		if done && tok == nil {
			return nil
		}
		reply, _, err := srv.Step(tok)
		if err != nil {
			return err
		}
		challenge = reply
	}
	return errors.New("exchange did not finish")
}

func TestScramRoundTripBothHashesAndEscapedNames(t *testing.T) {
	if err := exchange(t, ScramSHA512("a=b,c", "s3cret"), "SCRAM-SHA-512", "s3cret"); err != nil {
		t.Fatalf("SHA-512: %v", err)
	}
	if err := exchange(t, ScramSHA256("a=b,c", "s3cret"), "SCRAM-SHA-256", "s3cret"); err != nil {
		t.Fatalf("SHA-256: %v", err)
	}
	if err := exchange(t, ScramSHA512("a=b,c", "wrong"), "SCRAM-SHA-512", "s3cret"); !errors.Is(err, ErrAuth) {
		t.Fatalf("bad password: %v", err)
	}
}

func TestScramClientRejectsBadServerMessages(t *testing.T) {
	v := vectors[1]
	step2 := func(serverFirst string) error {
		sess, _ := v.client.WithNonce(v.clientNonce).Begin(context.Background())
		sess.Step(nil)
		_, _, err := sess.Step([]byte(serverFirst))
		return err
	}
	for name, sf := range map[string]string{
		"nonce not extended": "r=someoneelse,s=W22ZaJ0SNY7soEsUEjb6gQ==,i=4096",
		"same nonce":         "r=rOprNGfwEbeRWgbNEkqO,s=W22ZaJ0SNY7soEsUEjb6gQ==,i=4096",
		"low iterations":     "r=rOprNGfwEbeRWgbNEkqOx,s=W22ZaJ0SNY7soEsUEjb6gQ==,i=1000",
		"bad salt":           "r=rOprNGfwEbeRWgbNEkqOx,s=!!,i=4096",
		"extension":          "m=ext,r=rOprNGfwEbeRWgbNEkqOx,s=W22ZaJ0SNY7soEsUEjb6gQ==,i=4096",
		"garbage":            "nonsense",
	} {
		if err := step2(sf); err == nil {
			t.Errorf("%s: accepted %q", name, sf)
		}
	}
	// A wrong server signature, or a server error, fails the last step.
	for _, final := range []string{"v=AAAA", "e=invalid-proof"} {
		sess, _ := v.client.WithNonce(v.clientNonce).Begin(context.Background())
		sess.Step(nil)
		sess.Step([]byte(v.serverFirst))
		if _, _, err := sess.Step([]byte(final)); err == nil {
			t.Errorf("accepted server-final %q", final)
		}
	}
}

func TestPlainTokenAndParse(t *testing.T) {
	sess, _ := Plain{User: "alice", Pass: "pw"}.Begin(context.Background())
	tok, done, err := sess.Step(nil)
	if err != nil || !done || string(tok) != "\x00alice\x00pw" {
		t.Fatalf("token %q %v %v", tok, done, err)
	}
	if _, _, err := sess.Step(nil); err == nil {
		t.Fatal("second PLAIN step accepted")
	}
	authz, u, p, err := ParsePlain(tok)
	if err != nil || authz != "" || u != "alice" || p != "pw" {
		t.Fatalf("parse: %q %q %q %v", authz, u, p, err)
	}
	for _, bad := range []string{"", "nozero", "\x00a", "\x00a\x00b\x00c"} {
		if _, _, _, err := ParsePlain([]byte(bad)); err == nil {
			t.Errorf("parsed %q", bad)
		}
	}
	if strings.Contains(Plain{}.Mechanism(), "SCRAM") {
		t.Fatal("mechanism name")
	}
}

func TestUnescapeName(t *testing.T) {
	if s, err := unescapeName("a=3Db=2Cc"); err != nil || s != "a=b,c" {
		t.Fatalf("%q %v", s, err)
	}
	if _, err := unescapeName("a=XY"); err == nil {
		t.Fatal("bad escape accepted")
	}
}
