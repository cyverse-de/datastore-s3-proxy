package s3

import (
	"encoding/xml"
	"io"
	"log/slog"
	"net/http"
	"sync"
	"time"
)

// keepAliveInterval is how often Complete sends whitespace while it
// assembles a large object, so clients and gateways don't time out.
const keepAliveInterval = 10 * time.Second

// keepAliveWriter sends a 200 and then whitespace until the final XML body
// is ready.
type keepAliveWriter struct {
	mu   sync.Mutex
	w    http.ResponseWriter
	rc   *http.ResponseController
	stop chan struct{}
	done chan struct{}
}

func startKeepAlive(w http.ResponseWriter) *keepAliveWriter {
	w.Header().Set("Content-Type", "application/xml")
	w.WriteHeader(http.StatusOK)
	kw := &keepAliveWriter{w: w, rc: http.NewResponseController(w), stop: make(chan struct{}), done: make(chan struct{})}
	kw.write(xml.Header)

	go func() {
		defer close(kw.done)
		ticker := time.NewTicker(keepAliveInterval)
		defer ticker.Stop()
		for {
			select {
			case <-kw.stop:
				return
			case <-ticker.C:
				kw.write(" ")
			}
		}
	}()
	return kw
}

func (kw *keepAliveWriter) write(s string) {
	kw.mu.Lock()
	defer kw.mu.Unlock()
	if _, err := io.WriteString(kw.w, s); err != nil {
		return
	}
	if err := kw.rc.Flush(); err != nil {
		slog.Debug("flushing a keep-alive failed; the client probably disconnected", "error", err)
	}
}

func (kw *keepAliveWriter) finish(v any) {
	close(kw.stop)
	<-kw.done
	kw.mu.Lock()
	defer kw.mu.Unlock()
	writeXMLElement(kw.w, v)
}
