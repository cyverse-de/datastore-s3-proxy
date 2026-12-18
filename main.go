// Command datastore-s3-proxy serves one DE user's Data Store files to that
// user's Substrate agents over the S3 API.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"syscall"
	"time"

	"github.com/sirupsen/logrus"

	"github.com/cyverse-de/datastore-s3-proxy/internal/auth"
	"github.com/cyverse-de/datastore-s3-proxy/internal/bucketmap"
	"github.com/cyverse-de/datastore-s3-proxy/internal/s3"
	"github.com/cyverse-de/datastore-s3-proxy/internal/store"
)

const (
	DefaultListenAddr     = ":8080"
	DefaultIRODSPort      = 1247
	DefaultMaxConnections = 8
	DefaultConnectionWait = 5 * time.Second
	DefaultRegion         = "us-east-1"
	DefaultJWKSTimeout    = 10 * time.Second
	DefaultUploadExpiry   = 7 * 24 * time.Hour
	DefaultSweepInterval  = time.Hour
	DefaultWriterIdle     = 30 * time.Minute
	DefaultShutdownWait   = 30 * time.Second
)

type config struct {
	listenAddr    string
	tlsCert       string
	tlsKey        string
	irods         store.IRODSConfig
	auth          auth.Config
	bucketMapFile string
	region        string
	stagingRoot   string
	uploadExpiry  time.Duration
	sweepInterval time.Duration
	maxInPlace    int
	writerIdle    time.Duration
}

func envString(name, def string) string {
	if v, ok := os.LookupEnv(name); ok {
		return v
	}
	return def
}

// envParsed returns the parsed environment variable, or def when it's unset.
func envParsed[T any](name string, def T, parse func(string) (T, error)) T {
	v, ok := os.LookupEnv(name)
	if !ok {
		return def
	}
	parsed, err := parse(v)
	if err != nil {
		slog.Error("ignoring an invalid environment variable; using the default", "name", name, "value", v, "default", def, "error", err)
		return def
	}
	return parsed
}

// loadConfig reads flags, each defaulting to its environment variable. The
// iRODS password is read only from the environment, falling back to a flag,
// so it doesn't show up in process listings when the environment is used.
func loadConfig(args []string) (*config, error) {
	fs := flag.NewFlagSet("datastore-s3-proxy", flag.ContinueOnError)
	c := &config{}

	fs.StringVar(&c.listenAddr, "listen", envString("LISTEN_ADDR", DefaultListenAddr), "address to serve on (LISTEN_ADDR)")
	fs.StringVar(&c.tlsCert, "tls-cert", envString("TLS_CERT_FILE", ""), "TLS certificate; serves plain HTTP when unset (TLS_CERT_FILE)")
	fs.StringVar(&c.tlsKey, "tls-key", envString("TLS_KEY_FILE", ""), "TLS private key (TLS_KEY_FILE)")

	fs.StringVar(&c.irods.Host, "irods-host", envString("IRODS_HOST", ""), "iRODS host (IRODS_HOST)")
	fs.IntVar(&c.irods.Port, "irods-port", envParsed("IRODS_PORT", DefaultIRODSPort, strconv.Atoi), "iRODS port (IRODS_PORT)")
	fs.StringVar(&c.irods.Zone, "irods-zone", envString("IRODS_ZONE", ""), "iRODS zone (IRODS_ZONE)")
	fs.StringVar(&c.irods.ProxyUser, "irods-proxy-user", envString("IRODS_PROXY_USER", ""), "rodsadmin user the proxy authenticates as (IRODS_PROXY_USER)")
	passwordFlag := fs.String("irods-proxy-password", "", "proxy user's password; prefer IRODS_PROXY_PASSWORD")
	fs.StringVar(&c.irods.ClientUser, "user", envString("DE_USER", ""), "DE user the proxy acts for (DE_USER)")
	fs.StringVar(&c.irods.DefaultResource, "irods-resource", envString("IRODS_DEFAULT_RESOURCE", ""), "default iRODS resource for new data objects (IRODS_DEFAULT_RESOURCE)")
	fs.IntVar(&c.irods.MaxConnections, "max-connections", envParsed("MAX_IRODS_CONNECTIONS", DefaultMaxConnections, strconv.Atoi), "cap on concurrent iRODS operations (MAX_IRODS_CONNECTIONS)")
	fs.DurationVar(&c.irods.ConnectionWait, "connection-wait", envParsed("IRODS_CONNECTION_WAIT", DefaultConnectionWait, time.ParseDuration), "how long a request waits for a free iRODS connection before getting SlowDown (IRODS_CONNECTION_WAIT)")

	fs.StringVar(&c.auth.Issuer, "jwt-issuer", envString("JWT_ISSUER", ""), "actor JWT issuer (JWT_ISSUER)")
	fs.StringVar(&c.auth.Audience, "jwt-audience", envString("JWT_AUDIENCE", ""), "required actor JWT audience (JWT_AUDIENCE)")
	fs.StringVar(&c.auth.JWKSURL, "jwks-url", envString("JWKS_URL", ""), "JWKS URL; defaults to <issuer>/openid/v1/jwks (JWKS_URL)")
	fs.StringVar(&c.auth.CAFile, "jwks-ca-file", envString("JWKS_CA_FILE", ""), "CA bundle for the JWKS endpoint (JWKS_CA_FILE)")
	fs.StringVar(&c.auth.ServerName, "jwks-server-name", envString("JWKS_SERVER_NAME", ""), "TLS server name override for the JWKS endpoint (JWKS_SERVER_NAME)")
	fs.DurationVar(&c.auth.Timeout, "jwks-timeout", envParsed("JWKS_TIMEOUT", DefaultJWKSTimeout, time.ParseDuration), "timeout for fetching the JWKS (JWKS_TIMEOUT)")
	fs.StringVar(&c.auth.Atespace, "atespace", envString("ATESPACE", ""), "the only atespace whose actors may use this proxy (ATESPACE)")

	fs.StringVar(&c.bucketMapFile, "bucket-map", envString("BUCKET_MAP_FILE", ""), "JSON file mapping actor → bucket → iRODS path (BUCKET_MAP_FILE)")
	fs.StringVar(&c.region, "region", envString("REGION", DefaultRegion), "region reported to clients (REGION)")
	fs.StringVar(&c.stagingRoot, "staging-root", envString("STAGING_ROOT", ""), "collection for in-progress multipart uploads; defaults to /<zone>/home/<user>/.datastore-s3-proxy (STAGING_ROOT)")
	fs.DurationVar(&c.uploadExpiry, "upload-expiry", envParsed("UPLOAD_EXPIRY", DefaultUploadExpiry, time.ParseDuration), "age at which abandoned multipart uploads are removed (UPLOAD_EXPIRY)")
	fs.IntVar(&c.maxInPlace, "max-in-place-uploads", envParsed("MAX_IN_PLACE_UPLOADS", -1, strconv.Atoi), "multipart uploads that may write parts in place at once, each holding an iRODS connection; 0 stages every part; defaults to half of MAX_IRODS_CONNECTIONS, at most MAX_IRODS_CONNECTIONS-2 (MAX_IN_PLACE_UPLOADS)")
	fs.DurationVar(&c.writerIdle, "in-place-idle-timeout", envParsed("IN_PLACE_IDLE_TIMEOUT", DefaultWriterIdle, time.ParseDuration), "how long an upload may go without parts before its in-place writer is closed and its later parts are staged (IN_PLACE_IDLE_TIMEOUT)")
	fs.DurationVar(&c.sweepInterval, "sweep-interval", envParsed("SWEEP_INTERVAL", DefaultSweepInterval, time.ParseDuration), "how often to look for abandoned multipart uploads (SWEEP_INTERVAL)")

	if err := fs.Parse(args); err != nil {
		return nil, err
	}

	c.irods.ProxyPassword = envString("IRODS_PROXY_PASSWORD", *passwordFlag)
	if c.stagingRoot == "" {
		c.stagingRoot = fmt.Sprintf("/%s/home/%s/.datastore-s3-proxy", c.irods.Zone, c.irods.ClientUser)
	}
	if c.maxInPlace < 0 {
		c.maxInPlace = max(0, min(c.irods.MaxConnections/2, c.irods.MaxConnections-2))
	}
	return c, c.validate()
}

func (c *config) validate() error {
	var errs []error
	required := []struct{ name, value string }{
		{"IRODS_HOST", c.irods.Host},
		{"IRODS_ZONE", c.irods.Zone},
		{"IRODS_PROXY_USER", c.irods.ProxyUser},
		{"IRODS_PROXY_PASSWORD", c.irods.ProxyPassword},
		{"DE_USER", c.irods.ClientUser},
		{"JWT_ISSUER", c.auth.Issuer},
		{"JWT_AUDIENCE", c.auth.Audience},
		{"ATESPACE", c.auth.Atespace},
		{"BUCKET_MAP_FILE", c.bucketMapFile},
	}
	for _, r := range required {
		if r.value == "" {
			errs = append(errs, fmt.Errorf("%s is required", r.name))
		}
	}
	// Completing a multipart upload reads a part while writing the result.
	if c.irods.MaxConnections < 2 {
		errs = append(errs, errors.New("MAX_IRODS_CONNECTIONS must be at least 2"))
	}
	// Completing an upload in place can copy a staged part, which needs two
	// connections besides the ones open writers hold.
	if c.maxInPlace > 0 && c.maxInPlace > c.irods.MaxConnections-2 {
		errs = append(errs, errors.New("MAX_IN_PLACE_UPLOADS must be at most MAX_IRODS_CONNECTIONS-2"))
	}
	if c.writerIdle <= 0 {
		errs = append(errs, errors.New("IN_PLACE_IDLE_TIMEOUT must be positive"))
	}
	if (c.tlsCert == "") != (c.tlsKey == "") {
		errs = append(errs, errors.New("TLS_CERT_FILE and TLS_KEY_FILE must be set together"))
	}
	return errors.Join(errs...)
}

func main() {
	slog.SetDefault(slog.New(slog.NewJSONHandler(os.Stdout, nil)))
	// go-irodsclient logs every connection at info level through logrus.
	logrus.SetLevel(logrus.WarnLevel)
	if err := run(); err != nil {
		slog.Error("datastore-s3-proxy failed", "error", err)
		os.Exit(1)
	}
}

func run() error {
	cfg, err := loadConfig(os.Args[1:])
	if err != nil {
		return err
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	buckets, err := bucketmap.NewFile(cfg.bucketMapFile)
	if err != nil {
		return err
	}
	authenticator, err := auth.NewJWTAuthenticator(ctx, cfg.auth)
	if err != nil {
		return err
	}
	st, err := store.NewIRODS(cfg.irods)
	if err != nil {
		return err
	}
	defer st.Close()

	srv := s3.New(s3.Config{
		Store:             st,
		Buckets:           buckets,
		Auth:              authenticator,
		User:              cfg.irods.ClientUser,
		Region:            cfg.region,
		StagingRoot:       cfg.stagingRoot,
		MaxInPlaceUploads: cfg.maxInPlace,
	})
	go runEvery(ctx, cfg.writerIdle/2, func() { srv.CloseIdleWriters(ctx, cfg.writerIdle) })

	go runEvery(ctx, cfg.sweepInterval, func() { srv.SweepStaleUploads(ctx, cfg.uploadExpiry) })

	httpServer := &http.Server{
		Addr:              cfg.listenAddr,
		Handler:           srv,
		ReadHeaderTimeout: 30 * time.Second,
		IdleTimeout:       5 * time.Minute,
	}
	errc := make(chan error, 1)
	go func() {
		slog.Info("serving", "addr", cfg.listenAddr, "user", cfg.irods.ClientUser, "atespace", cfg.auth.Atespace, "tls", cfg.tlsCert != "")
		if cfg.tlsCert != "" {
			errc <- httpServer.ListenAndServeTLS(cfg.tlsCert, cfg.tlsKey)
		} else {
			errc <- httpServer.ListenAndServe()
		}
	}()

	select {
	case err := <-errc:
		return err
	case <-ctx.Done():
	}
	shutdownCtx, cancel := context.WithTimeout(context.Background(), DefaultShutdownWait)
	defer cancel()
	return httpServer.Shutdown(shutdownCtx)
}

// runEvery runs fn now and then every interval until ctx is done.
func runEvery(ctx context.Context, interval time.Duration, fn func()) {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		fn()
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}
