package api

import (
	"crypto/tls"
	"log"
	"log/slog"
	"net"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/asadawan01/frondro/apps/backend/internal/enrollment"
)

// The enrollment listener's limits (spec L2-M5-B12 §6.3). ReadHeaderTimeout also bounds the TLS handshake.
const (
	enrollReadHeaderTimeout = 5 * time.Second
	enrollReadTimeout       = 10 * time.Second
	enrollWriteTimeout      = 30 * time.Second // above the 20 s of a redemption
	enrollMaxHeaderBytes    = 8 << 10
	// EnrollMaxConnections is how many connections LimitConnections is given; the next ones wait.
	EnrollMaxConnections = 64
)

// NewEnrollServer serves h with c's certificate: HTTP/1.1 only and one request for each connection, so the
// connection limit bounds the work (D27). Start it with ServeTLS and no files.
func NewEnrollServer(h http.Handler, c *enrollment.Central, logger *slog.Logger) *http.Server {
	var protocols http.Protocols
	protocols.SetHTTP1(true)
	s := &http.Server{
		Handler:                      h,
		TLSConfig:                    &tls.Config{MinVersion: tls.VersionTLS12, Certificates: []tls.Certificate{c.Certificate}},
		Protocols:                    &protocols,
		DisableGeneralOptionsHandler: true, // OPTIONS * is another path too
		ReadHeaderTimeout:            enrollReadHeaderTimeout,
		ReadTimeout:                  enrollReadTimeout,
		WriteTimeout:                 enrollWriteTimeout,
		MaxHeaderBytes:               enrollMaxHeaderBytes,
		ErrorLog:                     log.New(enrollErrorLog{logger}, "", 0),
	}
	s.SetKeepAlivesEnabled(false)
	return s
}

// enrollErrorLog turns the server's own messages into structured lines. Any scanner causes failed handshakes,
// so they are Debug (D19).
type enrollErrorLog struct{ log *slog.Logger }

func (l enrollErrorLog) Write(p []byte) (int, error) {
	text, write := strings.TrimSpace(string(p)), l.log.Warn
	if strings.HasPrefix(text, "http: TLS handshake error") {
		write = l.log.Debug
	}
	write("enrollment listener", slog.String("error", text))
	return len(p), nil
}

// LimitConnections accepts at most n connections of ln at a time; the next ones wait in the kernel.
func LimitConnections(ln net.Listener, n int) net.Listener {
	return &limitedListener{Listener: ln, places: make(chan struct{}, n), closed: make(chan struct{})}
}

type limitedListener struct {
	net.Listener
	places chan struct{}
	closed chan struct{} // ends an Accept that waits for a place
	once   sync.Once
}

func (l *limitedListener) Accept() (net.Conn, error) {
	select {
	case l.places <- struct{}{}:
	case <-l.closed:
		return nil, net.ErrClosed
	}
	c, err := l.Listener.Accept()
	if err != nil {
		<-l.places
		return nil, err
	}
	return &limitedConn{Conn: c, release: sync.OnceFunc(func() { <-l.places })}, nil
}

func (l *limitedListener) Close() error {
	l.once.Do(func() { close(l.closed) })
	return l.Listener.Close()
}

// limitedConn gives its place back when it is closed, once however often that is.
type limitedConn struct {
	net.Conn
	release func()
}

func (c *limitedConn) Close() error {
	defer c.release()
	return c.Conn.Close()
}
