package s3

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/url"
	"sync"
	"time"

	"github.com/navidrome/navidrome/log"
)

const loopbackHeaderTimeout = 10 * time.Second

type loopbackServer struct {
	lock  sync.RWMutex
	addr  string
	files map[string]*stream
}

var loopback = &loopbackServer{files: map[string]*stream{}}

func (l *loopbackServer) publish(file *stream) (string, func(), error) {
	l.lock.Lock()
	defer l.lock.Unlock()
	if l.addr == "" {
		if err := l.listen(); err != nil {
			return "", nil, err
		}
	}
	token := rand.Text()
	l.files[token] = file
	fileURL := url.URL{Scheme: "http", Host: l.addr, Path: "/" + token + "/" + file.version.name}
	return fileURL.String(), func() { l.withdraw(token) }, nil
}

func (l *loopbackServer) withdraw(token string) {
	l.lock.Lock()
	defer l.lock.Unlock()
	delete(l.files, token)
}

func (l *loopbackServer) listen() error {
	listener, err := (&net.ListenConfig{}).Listen(context.Background(), "tcp", "127.0.0.1:0")
	if err != nil {
		return fmt.Errorf("listening for external programs: %w", err)
	}
	mux := http.NewServeMux()
	mux.HandleFunc("GET /{token}/{name}", l.serve)
	server := &http.Server{Handler: mux, ReadHeaderTimeout: loopbackHeaderTimeout}
	go func() {
		if err := server.Serve(listener); !errors.Is(err, http.ErrServerClosed) {
			log.Error("S3: Server for external programs stopped", err)
		}
	}()
	l.addr = listener.Addr().String()
	return nil
}

func (l *loopbackServer) serve(w http.ResponseWriter, r *http.Request) {
	l.lock.RLock()
	file, ok := l.files[r.PathValue("token")]
	l.lock.RUnlock()
	if !ok {
		http.NotFound(w, r)
		return
	}
	reader := file.reopen()
	defer reader.Close()
	w.Header().Set("Content-Type", "application/octet-stream")
	http.ServeContent(w, r, "", file.version.modTime, reader)
}
