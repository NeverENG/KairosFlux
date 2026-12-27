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
)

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
	data, err := json.Marshal(map[string]any{"skill": skill, "input": json.RawMessage(args)})
	if err != nil {
		return err
	}
	cid := rand.Text()
	m := message{ID: rand.Text(), ContextID: cid, Role: "ROLE_USER", Parts: []part{{MediaType: "application/json", Data: data}}}
	body, err := json.Marshal(map[string]message{"message": m})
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
	if res.StatusCode == http.StatusTooManyRequests {
		// Drain small overload responses so the transport can reuse the connection.
		_, _ = io.Copy(io.Discard, io.LimitReader(res.Body, limit+1))
		return nil, ErrBusy
	}
	if res.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("a2a: HTTP status %d", res.StatusCode)
	}
	typ, _, err := mime.ParseMediaType(res.Header.Get("Content-Type"))
	if err != nil || typ != expected {
		return nil, errors.New("a2a: unexpected response type")
	}
	raw, err := io.ReadAll(io.LimitReader(res.Body, limit+1))
	if err != nil {
		return nil, err
	}

	if len(raw) > limit {
		return nil, errors.New("a2a: response exceeds 64 KiB")
	}
	return raw, nil
}
