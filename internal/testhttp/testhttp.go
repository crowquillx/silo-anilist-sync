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
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
)

// Server stands in for httptest.Server. Its URL works with every client that
// uses http.DefaultTransport.
type Server struct {
	URL     string
	host    string
	answer  http.RoundTripper
	running sync.WaitGroup
}

var (
	servers sync.Map // of *Server by host
	created atomic.Int64
	routed  = router{http.DefaultTransport}
)

func init() { http.DefaultTransport = routed }

// router hands requests for a Server to it and all others on.
type router struct{ next http.RoundTripper }

func (r router) RoundTrip(req *http.Request) (*http.Response, error) {
	if server, ok := servers.Load(req.URL.Host); ok {
		return server.(*Server).answer.RoundTrip(req)
	}
	if strings.HasSuffix(req.URL.Host, domain) {
		return nil, errors.New("connection refused: the test server is closed")
	}
	return r.next.RoundTrip(req)
}

const domain = ".testhttp.invalid"

// Serve gives transport, which answers all by itself, a URL of its own.
func Serve(transport http.RoundTripper) *Server {
	return (&Server{answer: transport}).start()
}

// NewServer starts serving handler.
func NewServer(handler http.Handler) *Server {
	s := &Server{}
	s.answer = handlerTransport{handler, &s.running}
	return s.start()
}

func (s *Server) start() *Server {
	s.host = strconv.FormatInt(created.Add(1), 10) + domain
	s.URL = "http://" + s.host
	servers.Store(s.host, s)
	return s
}

// Close makes every further request fail and waits for the handlers.
func (s *Server) Close() {
	servers.Delete(s.host)
	s.running.Wait()
}

// Client returns a client without a timeout.
func (s *Server) Client() *http.Client { return &http.Client{Transport: routed} }

type handlerTransport struct {
	handler http.Handler
	running *sync.WaitGroup
}

// RoundTrip answers with what the handler wrote once it is done.
func (h handlerTransport) RoundTrip(req *http.Request) (*http.Response, error) {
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
	h.running.Go(func() {
		defer func() { done <- recover() }()
		h.handler.ServeHTTP(recorder, received)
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
