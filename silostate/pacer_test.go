package silostate

import (
	"context"
	"errors"
	"io"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"
)

// limitedSilo answers like Silo's in-memory limiter: a bucket of burst
// requests that refills at limit a second. With windows, it counts each
// second's requests instead, like Silo's Redis limiter. A limit of 0 turns
// limiting off.
// Tests run it in a synctest bubble, so its waits take no real time.
type limitedSilo struct {
	limit, burst float64
	windows      bool
	latency      time.Duration
	// answer replaces the answer to the nth request, from 1, when it
	// returns one.
	answer func(n int) (*http.Response, error)

	mu       sync.Mutex
	requests int
	refused  int
	tokens   float64
	last     time.Time
}

func respond(status int, body string, header ...string) *http.Response {
	response := &http.Response{StatusCode: status, Header: http.Header{}, Body: io.NopCloser(strings.NewReader(body))}
	for i := 0; i+1 < len(header); i += 2 {
		response.Header.Set(header[i], header[i+1])
	}
	return response
}

func (s *limitedSilo) RoundTrip(*http.Request) (*http.Response, error) {
	time.Sleep(s.latency)
	s.mu.Lock()
	defer s.mu.Unlock()
	s.requests++
	if s.answer != nil {
		if response, err := s.answer(s.requests); response != nil || err != nil {
			return response, err
		}
	}
	const body = `{"items":[{"file_name":"a.mkv"}]}`
	if s.limit == 0 {
		return respond(http.StatusOK, body), nil
	}
	now := time.Now()
	if s.last.IsZero() || (s.windows && now.Unix() != s.last.Unix()) {
		s.tokens = s.burst
	} else if !s.windows {
		s.tokens = min(s.burst, s.tokens+now.Sub(s.last).Seconds()*s.limit)
	}
	s.last = now
	limit := strconv.Itoa(int(s.limit))
	if s.tokens < 1 {
		s.refused++
		return respond(http.StatusTooManyRequests, "", "Retry-After", "1", "X-RateLimit-Limit", limit), nil
	}
	s.tokens--
	return respond(http.StatusOK, body, "X-RateLimit-Limit", limit), nil
}

func (s *limitedSilo) client() *Client {
	c := NewClient(Config{"http://silo", "api-secret", "p"})
	c.http.Transport = s
	return c
}

// readAll reads n items with four workers, like an index reading, and returns
// how long that took.
func readAll(t *testing.T, client *Client, n int) time.Duration {
	t.Helper()
	start := time.Now()
	work := make(chan int, n)
	for i := range n {
		work <- i
	}
	close(work)
	var wg sync.WaitGroup
	for range 4 {
		wg.Go(func() {
			for i := range work {
				if names, found, err := client.FileNames(context.Background(), strconv.Itoa(i)); err != nil || !found || len(names) != 1 {
					t.Errorf("read %d: names=%v found=%v err=%v", i, names, found, err)
				}
			}
		})
	}
	wg.Wait()
	return time.Since(start)
}

func TestPacedReadsStayUnderTheLimitSiloReports(t *testing.T) {
	for _, tc := range []struct {
		name         string
		limit, burst float64
		reads        int
		min, max     time.Duration
	}{
		{"standard key", 20, 20, 3000, 299 * time.Second, 301 * time.Second},
		{"elevated key", 100, 100, 3000, 59 * time.Second, 61 * time.Second},
		{"lowered limit", 2, 1, 60, 57 * time.Second, 65 * time.Second},
		{"limit below one a second, reported as 0", 0.5, 1, 20, 76 * time.Second, 95 * time.Second},
		{"limiting off", 0, 0, 3000, 0, 2 * time.Second},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				silo := &limitedSilo{limit: tc.limit, burst: tc.burst, latency: 2 * time.Millisecond}
				client := silo.client()
				took := readAll(t, client.Paced(NewPacer(time.Second)), tc.reads)
				if took < tc.min || took > tc.max {
					t.Errorf("took %v, want %v to %v", took, tc.min, tc.max)
				}
				// A limit below the assumed one may refuse the first few.
				if (tc.limit == 0 || tc.limit >= 20) && silo.refused != 0 {
					t.Errorf("refused %d requests", silo.refused)
				}
			})
		})
	}
}

func TestUnpacedReadsKeepTheirHeadroomDuringAReading(t *testing.T) {
	for _, windows := range []bool{false, true} {
		synctest.Test(t, func(t *testing.T) {
			silo := &limitedSilo{limit: 20, burst: 20, windows: windows, latency: 2 * time.Millisecond}
			client := silo.client()
			var reading sync.WaitGroup
			reading.Go(func() { readAll(t, client.Paced(NewPacer(time.Second)), 1000) })
			for range 10 {
				time.Sleep(8*time.Second + 137*time.Millisecond)
				// An export batch: ten file reads, one after another.
				start := time.Now()
				for i := range 10 {
					if _, _, err := client.FileNames(context.Background(), "export-"+strconv.Itoa(i)); err != nil {
						t.Errorf("windows=%v: %v", windows, err)
					}
				}
				if took := time.Since(start); took != 20*time.Millisecond {
					t.Errorf("batch took %v", took)
				}
			}
			reading.Wait()
			if silo.refused != 0 {
				t.Errorf("windows=%v: refused %d requests", windows, silo.refused)
			}
		})
	}
}

func TestPacedReadWaitsOutARefusal(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		// With no latency, the other workers could read any number of items in
		// the instant between the refusal and the pause.
		silo := &limitedSilo{latency: 2 * time.Millisecond, answer: func(n int) (*http.Response, error) {
			if n == 5 {
				return respond(http.StatusTooManyRequests, "", "Retry-After", "61"), nil
			}
			return nil, nil
		}}
		took := readAll(t, silo.client().Paced(NewPacer(time.Second)), 40)
		// Only the refused read is sent again, and all wait. Limiting showed
		// itself, so the rest keep to the default limit.
		if silo.requests != 41 || took < 64*time.Second || took > 66*time.Second {
			t.Fatalf("requests=%d took=%v", silo.requests, took)
		}
	})
}

func TestPacedReadRetriesTemporaryFailures(t *testing.T) {
	cut := func() (*http.Response, error) {
		response := respond(http.StatusOK, "")
		response.Body = io.NopCloser(io.MultiReader(strings.NewReader(`{"items":[`), failingReader{}))
		return response, nil
	}
	for name, fail := range map[string]func() (*http.Response, error){
		"502":                func() (*http.Response, error) { return respond(http.StatusBadGateway, ""), nil },
		"dropped connection": func() (*http.Response, error) { return nil, errors.New("connection reset") },
		"cut body":           cut,
	} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				silo := &limitedSilo{answer: func(n int) (*http.Response, error) {
					if n <= maxPacedFailures {
						return fail()
					}
					return nil, nil
				}}
				if took := readAll(t, silo.client().Paced(NewPacer(time.Second)), 1); silo.requests != 5 || took > 16*time.Second {
					t.Fatalf("requests=%d took=%v", silo.requests, took)
				}
				silo = &limitedSilo{answer: func(int) (*http.Response, error) { return fail() }}
				_, _, err := silo.client().Paced(NewPacer(time.Second)).FileNames(context.Background(), "a")
				var siloErr *Error
				if !errors.As(err, &siloErr) || siloErr.Kind != Temporary || silo.requests != 5 {
					t.Fatalf("requests=%d err=%v", silo.requests, err)
				}
			})
		})
	}
}

type failingReader struct{}

func (failingReader) Read([]byte) (int, error) { return 0, io.ErrUnexpectedEOF }

func TestReadsThatFailAtOnce(t *testing.T) {
	for _, tc := range []struct {
		name   string
		status int
		after  string
		paced  bool
		kind   Kind
	}{
		{"rejected key", 401, "", true, InvalidCredential},
		{"denied", 403, "", true, PermissionDenied},
		{"bad request", 400, "", true, Permanent},
		{"redirect", 302, "", true, Permanent},
		{"refused for too long", 429, "86400", true, RateLimited},
		{"refused beyond any duration", 429, "9223372036854775807", true, RateLimited},
		{"unpaced refusal", 429, "1", false, RateLimited},
		{"unpaced failure", 502, "", false, Temporary},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				silo := &limitedSilo{answer: func(int) (*http.Response, error) {
					return respond(tc.status, "private", "Retry-After", tc.after), nil
				}}
				client := silo.client()
				if tc.paced {
					client = client.Paced(NewPacer(time.Second))
				}
				start := time.Now()
				_, _, err := client.FileNames(context.Background(), "a")
				var siloErr *Error
				if !errors.As(err, &siloErr) || siloErr.Kind != tc.kind || silo.requests != 1 || time.Since(start) != 0 {
					t.Fatalf("err=%v requests=%d took=%v", err, silo.requests, time.Since(start))
				}
			})
		})
	}
}

func TestPacedRefusalsAreBounded(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		silo := &limitedSilo{answer: func(int) (*http.Response, error) { return respond(http.StatusTooManyRequests, ""), nil }}
		client := silo.client().Paced(NewPacer(time.Second))
		_, _, err := client.FileNames(context.Background(), "a")
		var siloErr *Error
		if !errors.As(err, &siloErr) || siloErr.Kind != RateLimited || silo.requests != maxPacedRefusals+1 {
			t.Fatalf("err=%v requests=%d", err, silo.requests)
		}
		// A canceled reading does not sit out the wait.
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		start := time.Now()
		if _, _, err := client.FileNames(ctx, "a"); err == nil || time.Since(start) != time.Second {
			t.Fatalf("err=%v after %v", err, time.Since(start))
		}
	})
}

func TestRetryAfter(t *testing.T) {
	now := time.Date(2026, 12, 24, 12, 0, 0, 0, time.UTC)
	for value, want := range map[string]time.Duration{
		"3":                             3 * time.Second,
		"Thu, 24 Dec 2026 12:00:40 GMT": 40 * time.Second,
		"Thu, 24 Dec 2026 11:00:00 GMT": unknownRetryAfter,
		"":                              unknownRetryAfter,
		"0":                             unknownRetryAfter,
		"soon":                          unknownRetryAfter,
	} {
		if got := retryAfter(http.Header{"Retry-After": {value}}, now); got != want {
			t.Errorf("Retry-After %q = %v, want %v", value, got, want)
		}
	}
}
