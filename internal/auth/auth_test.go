package auth

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"encoding/json"
	"encoding/pem"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/go-jose/go-jose/v4"
	"github.com/go-jose/go-jose/v4/jwt"
)

const (
	issuer   = "https://idp.ate-system.svc"
	audience = "https://datastore-s3-proxy"
	atespace = "u-abc"
)

type actorClaim struct {
	Atespace  string `json:"atespace"`
	ActorName string `json:"actorName"`
}

type testClaims struct {
	jwt.Claims
	Actor *actorClaim `json:"actor.ate.dev,omitempty"`
}

func TestAuthenticate(t *testing.T) {
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	otherKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	jwks := jose.JSONWebKeySet{Keys: []jose.JSONWebKey{{Key: key.Public(), KeyID: "k1", Algorithm: "ES256", Use: "sig"}}}

	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/openid/v1/jwks" {
			http.NotFound(w, r)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		if err := json.NewEncoder(w).Encode(jwks); err != nil {
			t.Error(err)
		}
	}))
	defer srv.Close()

	caFile := filepath.Join(t.TempDir(), "ca.pem")
	caPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: srv.Certificate().Raw})
	if err := os.WriteFile(caFile, caPEM, 0o600); err != nil {
		t.Fatal(err)
	}

	a, err := NewJWTAuthenticator(context.Background(), Config{
		Issuer:   issuer,
		Audience: audience,
		JWKSURL:  srv.URL + "/openid/v1/jwks",
		Atespace: atespace,
		CAFile:   caFile,
		Timeout:  5 * time.Second,
	})
	if err != nil {
		t.Fatal(err)
	}

	sign := func(signKey *ecdsa.PrivateKey, c testClaims) string {
		signer, err := jose.NewSigner(jose.SigningKey{Algorithm: jose.ES256, Key: signKey},
			(&jose.SignerOptions{}).WithType("JWT").WithHeader("kid", "k1"))
		if err != nil {
			t.Fatal(err)
		}
		token, err := jwt.Signed(signer).Claims(c).Serialize()
		if err != nil {
			t.Fatal(err)
		}
		return token
	}
	now := time.Now()
	valid := func() testClaims {
		return testClaims{
			Claims: jwt.Claims{
				Issuer:   issuer,
				Subject:  "actor/" + atespace + "/agent-1",
				Audience: jwt.Audience{audience},
				IssuedAt: jwt.NewNumericDate(now),
				Expiry:   jwt.NewNumericDate(now.Add(5 * time.Minute)),
			},
			Actor: &actorClaim{Atespace: atespace, ActorName: "agent-1"},
		}
	}

	tests := []struct {
		name      string
		header    string
		mutate    func(*testClaims)
		key       *ecdsa.PrivateKey
		wantActor string
	}{
		{name: "valid", wantActor: "agent-1"},
		{name: "no header", header: "-"},
		{name: "sigv4 header", header: "AWS4-HMAC-SHA256 Credential=placeholder"},
		{name: "wrong key", key: otherKey},
		{name: "expired", mutate: func(c *testClaims) { c.Expiry = jwt.NewNumericDate(now.Add(-time.Minute)) }},
		{name: "wrong audience", mutate: func(c *testClaims) { c.Audience = jwt.Audience{"https://elsewhere"} }},
		{name: "wrong issuer", mutate: func(c *testClaims) { c.Issuer = "https://evil" }},
		{name: "other atespace", mutate: func(c *testClaims) {
			c.Subject = "actor/u-other/agent-1"
			c.Actor = &actorClaim{Atespace: "u-other", ActorName: "agent-1"}
		}},
		{name: "not an actor", mutate: func(c *testClaims) { c.Subject = "system:serviceaccount:x:y" }},
		{name: "claim disagrees with subject", mutate: func(c *testClaims) { c.Actor.ActorName = "agent-2" }},
		{name: "no actor claim", mutate: func(c *testClaims) { c.Actor = nil }},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := valid()
			if tt.mutate != nil {
				tt.mutate(&c)
			}
			signKey := key
			if tt.key != nil {
				signKey = tt.key
			}
			r := httptest.NewRequest(http.MethodGet, "/bucket/key", nil)
			switch tt.header {
			case "":
				r.Header.Set("Authorization", "Bearer "+sign(signKey, c))
			case "-":
			default:
				r.Header.Set("Authorization", tt.header)
			}

			actor, err := a.Authenticate(r)
			if tt.wantActor == "" {
				if _, ok := errors.AsType[*Error](err); !ok {
					t.Fatalf("Authenticate = %+v, %v; want an *Error", actor, err)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if actor.Name != tt.wantActor || actor.Atespace != atespace {
				t.Errorf("actor = %+v", actor)
			}
		})
	}
}
