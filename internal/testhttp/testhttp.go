// Package testhttp serves HTTP handlers to tests from memory. Unlike with
// httptest.Server no goroutine waits for a network, so the clock of a synctest
// bubble moves on, and a test with real pacing and timeouts takes no time.
// Only tests may import it.
package testhttp

import (
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
)

// Server stands in for httptest.Server. Its URL works with every client that
// uses http.DefaultTransport and with Client.
type Server struct {
	URL     string
	handler http.Handler
	host    string
	closed  atomic.Bool
	running sync.WaitGroup
}

var (
	servers sync.Map // of *Server by host
	created atomic.Int64
)

func init() { http.DefaultTransport = router{http.DefaultTransport} }

// router hands requests for a Server to it and all others on.
type router struct{ next http.RoundTripper }

func (r router) RoundTrip(req *http.Request) (*http.Response, error) {
	if server, ok := servers.Load(req.URL.Host); ok {
		return server.(*Server).RoundTrip(req)
	}
	return r.next.RoundTrip(req)
}

// NewServer starts serving handler.
func NewServer(handler http.Handler) *Server {
	host := fmt.Sprintf("server-%d.test", created.Add(1))
	s := &Server{URL: "http://" + host, handler: handler, host: host}
	servers.Store(host, s)
	return s
}

// Close makes every further request fail and waits for the handlers.
func (s *Server) Close() {
	s.closed.Store(true)
	s.running.Wait()
}

// Client returns a client without a timeout.
func (s *Server) Client() *http.Client { return &http.Client{Transport: s} }

// RoundTrip answers with what the handler wrote once it is done.
func (s *Server) RoundTrip(req *http.Request) (*http.Response, error) {
	if s.closed.Load() {
		return nil, errors.New("connection refused: the test server is closed")
	}
	if req.Body != nil {
		defer req.Body.Close()
	}
	received := req.Clone(req.Context())
	received.RequestURI, received.Host = req.URL.RequestURI(), req.URL.Host
	if received.Body == nil {
		received.Body = http.NoBody
	}
	recorder := httptest.NewRecorder()
	done := make(chan any, 1)
	s.running.Go(func() {
		defer func() { done <- recover() }()
		s.handler.ServeHTTP(recorder, received)
	})
	select {
	case failure := <-done:
		if failure != nil {
			return nil, fmt.Errorf("the handler panicked: %v", failure)
		}
	case <-req.Context().Done():
		return nil, req.Context().Err()
	}
	response := recorder.Result()
	response.Request = req
	return response, nil
}
