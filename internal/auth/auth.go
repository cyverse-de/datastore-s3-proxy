// Package auth verifies the actor JWTs that Substrate's egress gateway
// injects into requests bound for the proxy.
package auth

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"net/http"
	"os"
	"strings"
	"time"

	"github.com/coreos/go-oidc/v3/oidc"
)

// Actor identifies the Substrate actor that sent a request.
type Actor struct {
	Atespace string
	Name     string
}

// Authenticator turns a request into the actor that sent it.
type Authenticator interface {
	Authenticate(r *http.Request) (*Actor, error)
}

// Error explains why a request was rejected. Its message is safe to return
// to the client.
type Error struct{ Reason string }

func (e *Error) Error() string { return e.Reason }

// Config configures a JWT verifier.
type Config struct {
	Issuer   string
	Audience string
	JWKSURL  string
	// Atespace is the only atespace whose actors may use this proxy.
	Atespace string
	// CAFile, if set, is the PEM bundle used to verify the JWKS endpoint.
	CAFile string
	// ServerName, if set, overrides the TLS server name used for the JWKS
	// endpoint, for reaching it through a port-forward.
	ServerName string
	Timeout    time.Duration
}

// JWTAuthenticator verifies actor JWTs against Substrate's JWKS.
type JWTAuthenticator struct {
	verifier *oidc.IDTokenVerifier
	atespace string
}

// NewJWTAuthenticator builds a verifier. Keys are fetched lazily and
// refreshed when a token names an unknown key.
func NewJWTAuthenticator(ctx context.Context, cfg Config) (*JWTAuthenticator, error) {
	if cfg.Issuer == "" || cfg.Audience == "" || cfg.Atespace == "" {
		return nil, errors.New("issuer, audience and atespace are all required")
	}
	jwksURL := cfg.JWKSURL
	if jwksURL == "" {
		jwksURL = strings.TrimSuffix(cfg.Issuer, "/") + "/openid/v1/jwks"
	}

	tlsConfig := &tls.Config{MinVersion: tls.VersionTLS12, ServerName: cfg.ServerName}
	if cfg.CAFile != "" {
		pem, err := os.ReadFile(cfg.CAFile)
		if err != nil {
			return nil, fmt.Errorf("reading JWKS CA bundle: %w", err)
		}
		pool := x509.NewCertPool()
		if !pool.AppendCertsFromPEM(pem) {
			return nil, fmt.Errorf("no certificates found in JWKS CA bundle %s", cfg.CAFile)
		}
		tlsConfig.RootCAs = pool
	}
	client := &http.Client{
		Timeout:   cfg.Timeout,
		Transport: &http.Transport{TLSClientConfig: tlsConfig, Proxy: http.ProxyFromEnvironment},
	}

	keySet := oidc.NewRemoteKeySet(oidc.ClientContext(ctx, client), jwksURL)
	verifier := oidc.NewVerifier(cfg.Issuer, keySet, &oidc.Config{
		ClientID:             cfg.Audience,
		SupportedSigningAlgs: []string{oidc.ES256},
	})
	return &JWTAuthenticator{verifier: verifier, atespace: cfg.Atespace}, nil
}

type actorClaims struct {
	Actor struct {
		Atespace  string `json:"atespace"`
		ActorName string `json:"actorName"`
	} `json:"actor.ate.dev"`
}

// Authenticate requires a valid actor JWT from this proxy's atespace in the
// Authorization header, where the egress gateway puts it in place of the
// client's SigV4 signature.
func (a *JWTAuthenticator) Authenticate(r *http.Request) (*Actor, error) {
	raw, ok := strings.CutPrefix(r.Header.Get("Authorization"), "Bearer ")
	if !ok || raw == "" {
		return nil, &Error{Reason: "no actor token; requests must reach the proxy through the Substrate egress gateway"}
	}

	token, err := a.verifier.Verify(r.Context(), raw)
	if err != nil {
		return nil, &Error{Reason: "invalid actor token: " + err.Error()}
	}

	actor, err := actorFromToken(token.Subject, func(v any) error { return token.Claims(v) })
	if err != nil {
		return nil, err
	}
	if actor.Atespace != a.atespace {
		return nil, &Error{Reason: fmt.Sprintf("actor %s/%s may not use this proxy", actor.Atespace, actor.Name)}
	}
	return actor, nil
}

// actorFromToken reads the actor from the actor.ate.dev claim and requires
// it to agree with the subject, actor/<atespace>/<name>.
func actorFromToken(subject string, claims func(any) error) (*Actor, error) {
	parts := strings.Split(subject, "/")
	if len(parts) != 3 || parts[0] != "actor" || parts[1] == "" || parts[2] == "" {
		return nil, &Error{Reason: fmt.Sprintf("token subject %q is not an actor", subject)}
	}

	var c actorClaims
	if err := claims(&c); err != nil {
		return nil, &Error{Reason: "unreadable token claims: " + err.Error()}
	}
	if c.Actor.Atespace != parts[1] || c.Actor.ActorName != parts[2] {
		return nil, &Error{Reason: "token actor claim doesn't match its subject"}
	}
	return &Actor{Atespace: parts[1], Name: parts[2]}, nil
}
