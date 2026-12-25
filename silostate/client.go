// Package silostate reads saved watched state for an explicitly selected Silo
// account and profile. It never writes watch history.
package silostate

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"time"
)

const requestTimeout = 5 * time.Second

// catalogRequestTimeout bounds one catalog listing request, which returns
// more than the watched check's item reads.
const catalogRequestTimeout = 15 * time.Second
const maxResponseBytes = 1 << 20

type Kind int

const (
	Temporary Kind = iota
	InvalidConfig
	InvalidCredential
	PermissionDenied
	RateLimited
	Permanent
)

// Error contains only fixed messages. Silo response bodies, URLs and transport
// errors may contain credentials and must not reach provider fault messages.
type Error struct {
	Kind    Kind
	message string
}

func (e *Error) Error() string { return e.message }

// RefusedError is a RateLimited Error with the wait Silo asks for.
type RefusedError struct {
	Err        *Error
	RetryAfter time.Duration
}

func (e *RefusedError) Error() string { return e.Err.Error() }
func (e *RefusedError) Unwrap() error { return e.Err }

type Config struct {
	BaseURL   string
	APIKey    string
	ProfileID string
}

func (c Config) Validate() error {
	u, err := url.Parse(c.BaseURL)
	if err != nil || u.Hostname() == "" || (u.Scheme != "https" && u.Scheme != "http") ||
		u.User != nil || u.RawQuery != "" || u.ForceQuery || u.Fragment != "" || u.Opaque != "" {
		return &Error{InvalidConfig, "Silo verification requires an HTTP or HTTPS server URL without credentials, query, or fragment"}
	}
	if strings.TrimSpace(c.APIKey) == "" || strings.ContainsAny(c.APIKey, "\r\n") {
		return &Error{InvalidConfig, "Silo verification requires a Silo API key"}
	}
	if strings.TrimSpace(c.ProfileID) == "" || strings.ContainsAny(c.ProfileID, "\r\n") {
		return &Error{InvalidConfig, "Silo verification requires a Silo profile ID"}
	}
	return nil
}

type Client struct {
	config Config
	http   *http.Client

	// primaryMu guards primary, the API key account's primary profile, which
	// validateProfile records. Silo shows file names to an administrator only
	// as that profile.
	primaryMu sync.Mutex
	primary   string

	// pacer is set for a client made by Paced.
	pacer *Pacer
}

func NewClient(config Config) *Client {
	return &Client{config: config, http: &http.Client{
		Timeout:       catalogRequestTimeout,
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}}
}

func (c *Client) ValidateProfile(ctx context.Context) error {
	if err := c.config.Validate(); err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(ctx, requestTimeout)
	defer cancel()
	return c.validateProfile(ctx)
}

// problem is the error body Silo sends: an RFC 9457 problem document, or
// the {error, message} body of servers before December 2026. It is read only
// to tell Silo's own errors apart and is never shown.
type problem struct {
	Type    string `json:"type"`
	Detail  string `json:"detail"`
	Error   string `json:"error"`
	Message string `json:"message"`
}

func (p problem) notFound(subject string) bool {
	if p.Error != "not_found" && !strings.HasSuffix(p.Type, "/not_found") {
		return false
	}
	return strings.Contains(strings.ToLower(p.Detail+" "+p.Message), subject)
}

func (c *Client) validateProfile(ctx context.Context) error {
	var response struct {
		Items []struct {
			ID        string `json:"id"`
			IsPrimary bool   `json:"is_primary"`
		} `json:"items"`
		problem
	}
	status, err := c.get(ctx, "/api/v2/profiles", &response)
	if err != nil {
		return err
	}
	if status == http.StatusNotFound {
		// Silo answers an unknown X-Profile-Id with its own not_found error;
		// any other 404 means the URL does not lead to Silo's API.
		if response.notFound("profile") {
			return &Error{InvalidConfig, "Silo profile ID was not found for this API key's account; check the profile ID"}
		}
		return &Error{Permanent, "Silo profile verification endpoint was not found; check the server URL"}
	}
	found := false
	for _, profile := range response.Items {
		if profile.ID == c.config.ProfileID {
			found = true
		}
		if profile.IsPrimary {
			c.primaryMu.Lock()
			c.primary = profile.ID
			c.primaryMu.Unlock()
		}
	}
	if found {
		return nil
	}
	return &Error{PermissionDenied, "Silo API key cannot access the selected profile; reconnect with the correct account and profile"}
}

// primaryProfile returns the API key account's primary profile, reading the
// account's profiles once.
func (c *Client) primaryProfile(ctx context.Context) (string, error) {
	c.primaryMu.Lock()
	primary := c.primary
	c.primaryMu.Unlock()
	if primary != "" {
		return primary, nil
	}
	if err := c.validateProfile(ctx); err != nil {
		return "", err
	}
	c.primaryMu.Lock()
	defer c.primaryMu.Unlock()
	return c.primary, nil
}

func (c *Client) Played(ctx context.Context, mediaItemID string) (bool, error) {
	if err := c.config.Validate(); err != nil {
		return false, err
	}
	if strings.TrimSpace(mediaItemID) == "" || mediaItemID == "." || mediaItemID == ".." {
		return false, &Error{InvalidConfig, "Silo watched verification requires an exact media item ID"}
	}
	// Share one deadline across both requests. A stale profile must never cause
	// the catalog endpoint to silently use the account's primary profile.
	ctx, cancel := context.WithTimeout(ctx, requestTimeout)
	defer cancel()
	if err := c.validateProfile(ctx); err != nil {
		return false, err
	}
	var item struct {
		ContentID string `json:"content_id"`
		UserState struct {
			Played *bool `json:"played"`
		} `json:"user_state"`
	}
	status, err := c.get(ctx, "/api/v2/catalog/items/"+url.PathEscape(mediaItemID), &item)
	if err != nil {
		return false, err
	}
	if status == http.StatusNotFound {
		return false, nil
	}
	if item.ContentID != mediaItemID {
		return false, &Error{Permanent, "Silo returned a different item during watched verification"}
	}
	return item.UserState.Played != nil && *item.UserState.Played, nil
}

func (c *Client) get(ctx context.Context, path string, target any) (int, error) {
	return c.getJSON(ctx, path, nil, target, "watched verification", maxResponseBytes)
}

// getJSON reads one Silo response into target. purpose names the request in
// the fixed error messages, and limit caps the body Silo may send.
func (c *Client) getJSON(ctx context.Context, path string, query url.Values, target any, purpose string, limit int64) (int, error) {
	return c.getJSONAs(ctx, c.config.ProfileID, path, query, target, purpose, limit)
}

// getJSONAs is getJSON read as profile rather than the configured one.
func (c *Client) getJSONAs(ctx context.Context, profile, path string, query url.Values, target any, purpose string, limit int64) (int, error) {
	address := strings.TrimRight(c.config.BaseURL, "/") + path
	if len(query) > 0 {
		address += "?" + query.Encode()
	}
	var status int
	var body []byte
	var err error
	if c.pacer != nil {
		status, body, err = c.fetchPaced(ctx, profile, address, purpose, limit)
	} else {
		status, _, body, err = c.fetch(ctx, profile, address, purpose, limit)
	}
	if err != nil {
		return status, err
	}
	if status == http.StatusNotFound {
		// A 404 body is read only to tell Silo's own errors apart. It is
		// never shown, so an unreadable one is not an error.
		_ = json.Unmarshal(body, target)
		return status, nil
	}
	if int64(len(body)) > limit || json.Unmarshal(body, target) != nil {
		return status, &Error{Temporary, "Silo returned an unreadable " + purpose + " response"}
	}
	return status, nil
}

// fetch sends one request and returns the status, headers and body of a 200
// or 404 answer. Any other answer is an error. A body over limit is cut one
// byte past it.
func (c *Client) fetch(ctx context.Context, profile, address, purpose string, limit int64) (int, http.Header, []byte, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, address, nil)
	if err != nil {
		return 0, nil, nil, &Error{InvalidConfig, "Silo server URL is invalid"}
	}
	req.Header.Set("Authorization", "Bearer "+c.config.APIKey)
	req.Header.Set("X-Profile-Id", profile)
	req.Header.Set("Accept", "application/json")
	response, err := c.http.Do(req)
	if err != nil {
		return 0, nil, nil, &Error{Temporary, "Silo " + purpose + " request failed; try again"}
	}
	defer response.Body.Close()
	switch response.StatusCode {
	case http.StatusOK:
	case http.StatusNotFound:
		body, _ := io.ReadAll(io.LimitReader(response.Body, 64<<10))
		return response.StatusCode, response.Header, body, nil
	case http.StatusUnauthorized:
		return response.StatusCode, response.Header, nil, &Error{InvalidCredential, "Silo API key was rejected; reconnect with a valid key"}
	case http.StatusForbidden:
		return response.StatusCode, response.Header, nil, &Error{PermissionDenied, "Silo denied " + purpose + " for the selected profile"}
	case http.StatusTooManyRequests:
		return response.StatusCode, response.Header, nil, &RefusedError{&Error{RateLimited, "Silo " + purpose + " reached its request limit; try again"}, retryAfter(response.Header, time.Now())}
	default:
		if response.StatusCode >= 500 || response.StatusCode == http.StatusRequestTimeout {
			return response.StatusCode, response.Header, nil, &Error{Temporary, "Silo " + purpose + " is temporarily unavailable"}
		}
		return response.StatusCode, response.Header, nil, &Error{Permanent, "Silo rejected " + purpose + "; check the server URL and profile"}
	}
	body, err := io.ReadAll(io.LimitReader(response.Body, limit+1))
	if err != nil {
		return response.StatusCode, response.Header, nil, &Error{Temporary, "Silo returned an unreadable " + purpose + " response"}
	}
	return response.StatusCode, response.Header, body, nil
}
