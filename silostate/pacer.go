package silostate

import (
	"context"
	"errors"
	"net/http"
	"strconv"
	"sync"
	"time"
)

const (
	// defaultKeyLimit is the requests a second Silo allows a standard API key
	// unless an administrator changed it. It is assumed until Silo says.
	defaultKeyLimit = 20
	// A pacer keeps to half the key's limit. The other half stays free for the
	// watched checks and the file reads of exports, which use the same key and
	// are not paced: at the default limit, ten a second. An
	// export batch can need more, so exports wait out a 429 themselves.
	pacedShare = 0.5

	// maxPacedFailures and maxPacedRefusals bound how often one read is sent
	// again after a temporary failure and after a 429.
	maxPacedFailures = 4
	maxPacedRefusals = 10

	// unknownRetryAfter is the wait after a 429 that names none. Silo's own
	// waits are at most about a minute, so a 429 that asks for more than
	// maxRetryAfter fails the read.
	unknownRetryAfter = 5 * time.Second
	maxRetryAfter     = 2 * time.Minute

	// slowKeyLimit stands for every limit below one request a second. Silo
	// cuts those to a whole number and reports 0, so this takes the middle.
	slowKeyLimit = 0.5
)

// Pacer keeps long background readings under the request limit of the Silo
// API key they share. Silo's v2 API does not tell the limit, so nothing is held
// back until it first refuses a request. From then on the pace is half the
// default limit. A limit that a proxy or another version reports is used
// instead.
type Pacer struct {
	backoff time.Duration

	mu       sync.Mutex
	interval time.Duration
	// next is when the next request may be sent, and resume when Silo takes
	// requests again after a 429.
	next    time.Time
	resume  time.Time
	refused bool
}

// NewPacer returns a pacer for one API key. backoff is the wait before a read
// that failed temporarily is sent again; it doubles with each failure.
func NewPacer(backoff time.Duration) *Pacer {
	return &Pacer{backoff: backoff, interval: paceInterval(defaultKeyLimit)}
}

func paceInterval(limit float64) time.Duration {
	return time.Duration(float64(time.Second) / (limit * pacedShare))
}

// wait returns once the next request may be sent, or with ctx's error.
func (p *Pacer) wait(ctx context.Context) error {
	for {
		p.mu.Lock()
		now := time.Now()
		at := p.next
		if at.Before(now) {
			at = now
		}
		p.next = at.Add(p.interval)
		p.mu.Unlock()
		if err := sleep(ctx, at.Sub(now)); err != nil {
			return err
		}
		// Another read may have been refused meanwhile.
		p.mu.Lock()
		paused := time.Now().Before(p.resume)
		p.mu.Unlock()
		if !paused {
			return nil
		}
	}
}

// accepted learns the key's limit from a successful answer, if that tells it.
func (p *Pacer) accepted(header http.Header) {
	limit, err := strconv.Atoi(header.Get("X-RateLimit-Limit"))
	p.mu.Lock()
	defer p.mu.Unlock()
	switch {
	case err == nil && limit > 0:
		p.interval = paceInterval(float64(limit))
	case err == nil && limit == 0:
		p.interval = paceInterval(slowKeyLimit)
	case p.refused:
		// There is a limit, though the answer does not tell it.
		p.interval = paceInterval(defaultKeyLimit)
	default:
		p.interval = 0
	}
}

// pause holds every read back for d after Silo refused one.
func (p *Pacer) pause(d time.Duration) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.refused = true
	if p.interval == 0 {
		p.interval = paceInterval(defaultKeyLimit)
	}
	if resume := time.Now().Add(d); resume.After(p.resume) {
		p.resume = resume
	}
	if p.next.Before(p.resume) {
		p.next = p.resume
	}
}

// Paced returns a client for long background readings. It sends its requests
// at p's pace, and sends one again when Silo refuses it with a 429 or fails
// temporarily, so a single failure does not lose the whole reading. Its reads
// can take minutes; the client's timeout bounds each request, not the read.
func (c *Client) Paced(p *Pacer) *Client {
	return &Client{config: c.config, http: c.http, pacer: p}
}

// fetchPaced is fetch at the pacer's pace, with retries. Errors that another
// try cannot fix are returned at once.
func (c *Client) fetchPaced(ctx context.Context, profile, address, purpose string, limit int64) (int, []byte, error) {
	failures, refusals := 0, 0
	for {
		if c.pacer.wait(ctx) != nil {
			return 0, nil, &Error{Temporary, "Silo " + purpose + " did not finish in time; try again"}
		}
		status, header, body, err := c.fetch(ctx, profile, address, purpose, limit)
		if status == http.StatusOK {
			c.pacer.accepted(header)
		}
		var siloErr *Error
		if !errors.As(err, &siloErr) {
			return status, body, err
		}
		switch siloErr.Kind {
		case RateLimited:
			refusals++
			delay := retryAfter(header, time.Now())
			if refusals > maxPacedRefusals || delay > maxRetryAfter {
				return status, nil, err
			}
			c.pacer.pause(delay)
		case Temporary:
			failures++
			if failures > maxPacedFailures || sleep(ctx, c.pacer.backoff<<(failures-1)) != nil {
				return status, nil, err
			}
		default:
			return status, nil, err
		}
	}
}

// retryAfter reads how long a 429 asks to wait, in seconds or as a date.
func retryAfter(header http.Header, now time.Time) time.Duration {
	value := header.Get("Retry-After")
	if seconds, err := strconv.Atoi(value); err == nil && seconds > 0 {
		// Compared as seconds, a huge value cannot overflow a Duration.
		if seconds > int(maxRetryAfter/time.Second) {
			return maxRetryAfter + time.Second
		}
		return time.Duration(seconds) * time.Second
	}
	if at, err := http.ParseTime(value); err == nil && at.After(now) {
		return at.Sub(now)
	}
	return unknownRetryAfter
}

// sleep waits for d, or returns ctx's error as soon as it is done.
func sleep(ctx context.Context, d time.Duration) error {
	if d <= 0 {
		return ctx.Err()
	}
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-timer.C:
		return ctx.Err()
	case <-ctx.Done():
		return ctx.Err()
	}
}
