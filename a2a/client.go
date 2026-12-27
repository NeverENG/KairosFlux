package a2a

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"mime"
	"net/http"
	"strings"
	"time"
)

// NewPooledClient makes an independent HTTP connection pool for repeated
// calls to an agent. Reuse it across skills and call CloseIdleConnections
// when retiring the agent. The timeout includes waiting for a connection.
// connections bounds TCP connections per host, not concurrent HTTP/2 streams.
// Use Limit on the server to bound in-flight skill invocations.
func NewPooledClient(base *http.Transport, connections int, timeout time.Duration) (*http.Client, error) {
	if base == nil || connections < 1 || timeout <= 0 {
		return nil, ErrInvalidInput
	}
	tr := base.Clone()
	tr.MaxConnsPerHost = connections
	tr.MaxIdleConnsPerHost = connections
	if tr.MaxIdleConns == 0 {
		tr.MaxIdleConns = connections
	}
	if tr.IdleConnTimeout == 0 {
		tr.IdleConnTimeout = 90 * time.Second
	}
	return &http.Client{Transport: tr, Timeout: timeout}, nil
}

// Call sends a single structured skill request to an operator-selected agent.
// Authentication and timeouts are supplied by the client and context.
func Call(ctx context.Context, client *http.Client, baseURL, skill string, input, output any) error {
	if client == nil || skill == "" || output == nil {
		return ErrInvalidInput
	}
	args, err := json.Marshal(input)
	if err != nil || len(args) == 0 || args[0] != '{' {
		return ErrInvalidInput
	}
	cid := rand.Text()
	body, err := encodeMessage(rand.Text(), cid, "ROLE_USER", invocation{Input: args, Skill: skill})
	const limit = 64 << 10
	if err != nil || len(body) > limit {
		return ErrInvalidInput
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, strings.TrimRight(baseURL, "/")+SendPath, bytes.NewReader(body))
	if err != nil {
		return err
	}
	req.Header.Set("A2A-Version", "1.0")
	req.Header.Set("Content-Type", mediaType)
	raw, err := exchange(client, req, mediaType)
	if err != nil {
		return err
	}
	var reply struct {
		Message message `json:"message"`
	}
	if json.Unmarshal(raw, &reply) != nil {
		return errors.New("a2a: invalid response")
	}
	msg := reply.Message
	if msg.ID == "" || msg.ContextID != cid || msg.TaskID != "" || msg.Role != "ROLE_AGENT" || len(msg.Parts) != 1 {
		return errors.New("a2a: unrelated response")
	}
	p := msg.Parts[0]
	if p.MediaType != "application/json" || p.Text != nil || p.Raw != nil || p.URL != nil || len(p.Data) == 0 || bytes.Equal(p.Data, []byte("null")) {
		return errors.New("a2a: invalid data part")
	}
	return json.Unmarshal(p.Data, output)
}

// Discover reads structured skill IDs at the configured origin. Remote
// interface URLs are never followed or used as authority.
func Discover(ctx context.Context, client *http.Client, baseURL string) ([]Skill, error) {
	if client == nil {
		return nil, ErrInvalidInput
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, strings.TrimRight(baseURL, "/")+CardPath, nil)
	if err != nil {
		return nil, err
	}
	data, err := exchange(client, req, "application/json")
	if err != nil {
		return nil, err
	}
	var card struct {
		Skills []Skill `json:"skills"`
	}
	if err := json.Unmarshal(data, &card); err != nil {
		return nil, err
	}
	seen := map[string]bool{}
	for _, s := range card.Skills {
		if s.ID == "" || seen[s.ID] {
			return nil, errors.New("a2a: invalid skill list")
		}
		seen[s.ID] = true
	}
	return card.Skills, nil
}

func exchange(client *http.Client, req *http.Request, expected string) ([]byte, error) {
	const limit = 64 << 10
	transport := *client
	transport.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	res, err := transport.Do(req)
	if err != nil {
		return nil, err
	}
	defer res.Body.Close()
	if res.StatusCode != http.StatusOK {
		// Consume bounded error bodies so repeated failures can reuse HTTP/1.1
		// connections. Never surface arbitrary remote messages to the caller.
		body := io.LimitReader(res.Body, limit+1)
		if res.StatusCode == http.StatusUnprocessableEntity && req.Method == http.MethodPost {
			raw, err := io.ReadAll(body)
			typ, _, typeErr := mime.ParseMediaType(res.Header.Get("Content-Type"))
			if err == nil && len(raw) <= limit && typeErr == nil && typ == mediaType && isResultLimit(raw) {
				return nil, ErrResultLimit
			}
		} else if res.StatusCode == http.StatusTooManyRequests || (res.ContentLength >= 0 && res.ContentLength <= limit) {
			_, _ = io.Copy(io.Discard, body)
		}
		if res.StatusCode == http.StatusTooManyRequests {
			return nil, ErrBusy
		}
		return nil, fmt.Errorf("a2a: HTTP status %d", res.StatusCode)
	}
	typ, _, err := mime.ParseMediaType(res.Header.Get("Content-Type"))
	if err != nil || typ != expected {
		return nil, errors.New("a2a: unexpected response type")
	}
	raw, err := readResponse(res.Body, res.ContentLength, limit)
	if err != nil {
		return nil, err
	}

	if len(raw) > limit {
		return nil, errors.New("a2a: response exceeds 64 KiB")
	}
	return raw, nil
}

// Content-Length is a reservation hint, never a trust boundary. Keep
// reading to EOF (or limit+1) even when the peer understates the size.
func readResponse(body io.Reader, size int64, limit int) ([]byte, error) {
	r := io.LimitReader(body, int64(limit)+1)
	if size <= bytes.MinRead || size > int64(limit) {
		return io.ReadAll(r)
	}
	// ReadFrom reserves MinRead bytes before each read, including EOF.
	buf := bytes.NewBuffer(make([]byte, 0, int(size)+bytes.MinRead))
	_, err := buf.ReadFrom(r)
	return buf.Bytes(), err
}

// Only the KairosFlux reason distinguishes a result limit from an unrelated 422.
func isResultLimit(raw []byte) bool {
	var reply struct {
		Error struct {
			Code    int         `json:"code"`
			Status  string      `json:"status"`
			Details []errorInfo `json:"details"`
		} `json:"error"`
	}
	if json.Unmarshal(raw, &reply) != nil || reply.Error.Code != http.StatusUnprocessableEntity || reply.Error.Status != "FAILED_PRECONDITION" {
		return false
	}
	for _, info := range reply.Error.Details {
		if info.Type == errorInfoType && info.Domain == resultLimitDomain && info.Reason == resultLimitReason {
			return true
		}
	}
	return false
}
