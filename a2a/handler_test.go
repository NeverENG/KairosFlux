package a2a

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestDiscoveryAndRouting(t *testing.T) {
	echo := Skill{ID: "echo", Name: "Echo", Description: "Return input", Tags: []string{"test"},
		Run: func(ctx context.Context, in json.RawMessage) (any, error) { return in, nil }}
	other := echo
	other.ID = "other"
	other.Run = func(context.Context, json.RawMessage) (any, error) { return nil, errors.New("private backend address") }
	const base = "http://localhost:8888"
	if _, err := NewHandler(base, "test", "test", echo, echo); err == nil {
		t.Fatal("duplicate skill")
	}
	h, err := NewHandler(base, "test", "test", other, echo)
	if err != nil {
		t.Fatal(err)
	}
	srv := httptest.NewServer(h)
	defer srv.Close()
	res, err := http.Get(srv.URL + CardPath)
	if err != nil {
		t.Fatal(err)
	}
	defer res.Body.Close()
	var card struct {
		Skills              []Skill
		SupportedInterfaces []struct{ URL, ProtocolBinding, ProtocolVersion string }
	}
	if err := json.NewDecoder(res.Body).Decode(&card); err != nil {
		t.Fatal(err)
	}
	if len(card.Skills) != 2 || card.Skills[1].ID != "echo" || len(card.SupportedInterfaces) != 1 {
		t.Fatalf("bad card: %+v", card)
	}
	iface := card.SupportedInterfaces[0]
	if iface.URL != base || iface.ProtocolBinding != "HTTP+JSON" || iface.ProtocolVersion != "1.0" {
		t.Fatal(iface)
	}
	const body = `{"message":{"messageId":"req","role":"ROLE_USER","contextId":"ctx","parts":[{"data":{"skill":"echo","input":{"count":3}}}]}}`
	for _, tc := range []struct {
		name, version, body string
		code                int
		want                string
	}{
		{"echo", "1.0", body, 200, `"data":{"count":3}`},
		{"missing version", "", body, 400, "VERSION_NOT_SUPPORTED"},
		{"old version", "0.3", body, 400, "VERSION_NOT_SUPPORTED"},
		{"unknown", "1.0", strings.Replace(body, "echo", "missing", 1), 400, "unknown skill"},
		{"backend", "1.0", strings.Replace(body, "echo", "other", 1), 500, "execution failed"},
		{"role", "1.0", strings.Replace(body, "ROLE_USER", "ROLE_AGENT", 1), 400, "ROLE_USER"},
		{"mixed", "1.0", strings.Replace(body, `"data":`, `"text":"bad","data":`, 1), 400, "CONTENT_TYPE_NOT_SUPPORTED"},
		{"trailing", "1.0", body + "{}", 400, "invalid JSON"},
		{"too large", "1.0", strings.Repeat(" ", 65536) + body, 413, "exceeds"},
		{"mode", "1.0", `{"configuration":{"acceptedOutputModes":["text/plain"]},` + body[1:], 400, "CONTENT_TYPE_NOT_SUPPORTED"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			req := httptest.NewRequest("POST", SendPath, strings.NewReader(tc.body))
			req.Header.Set("A2A-Version", tc.version)
			req.Header.Set("Content-Type", mediaType)
			w := httptest.NewRecorder()
			h.ServeHTTP(w, req)
			got := w.Body.String()
			if w.Code != tc.code || !strings.Contains(got, tc.want) || strings.Contains(got, "private") {
				t.Fatalf("%d %.500s", w.Code, got)
			}
			if w.Code == 200 && (!strings.Contains(got, `"contextId":"ctx"`) || !strings.Contains(got, "ROLE_AGENT")) {
				t.Fatal(got)
			}
		})
	}
}
