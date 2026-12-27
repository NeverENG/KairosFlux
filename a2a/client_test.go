package a2a

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestRejectUnrelatedReply(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", mediaType)
		w.Write([]byte(`{"message":{"messageId":"id","contextId":"old","role":"ROLE_AGENT","parts":[{"mediaType":"application/json","data":{"ok":true}}]}}`))
	}))
	defer server.Close()
	var reply map[string]bool
	if err := Call(context.Background(), server.Client(), server.URL, "test", struct{}{}, &reply); err == nil || reply != nil {
		t.Fatal("accepted unrelated reply")
	}
}

func TestResultLimitRequiresStructuredReason(t *testing.T) {
	const body = `{"error":{"code":422,"status":"FAILED_PRECONDITION","details":[{"@type":"type.googleapis.com/google.rpc.ErrorInfo","domain":"kairosflux","reason":"RESULT_LIMIT_EXCEEDED"}]}}`
	for _, tc := range []struct {
		name       string
		code       int
		media, raw string
		want       error
	}{
		{"limit", 422, mediaType, body, ErrResultLimit},
		{"busy", 429, mediaType, body, ErrBusy},
		{"backend", 500, mediaType, body, nil},
		{"foreign", 422, mediaType, strings.Replace(body, "kairosflux", "other", 1), nil},
		{"wrong media", 422, "text/plain", body, nil},
		{"wrong code", 422, mediaType, strings.Replace(body, "422", "400", 1), nil},
		{"incomplete", 422, mediaType, body[:len(body)-1], nil},
		{"oversized", 422, mediaType, body + strings.Repeat(" ", 65536), nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", tc.media)
				w.WriteHeader(tc.code)
				_, _ = w.Write([]byte(tc.raw))
			}))
			defer server.Close()
			var reply map[string]bool
			err := Call(t.Context(), server.Client(), server.URL, "test", struct{}{}, &reply)
			if err == nil || reply != nil || (tc.want != nil && err != tc.want) ||
				(tc.want == nil && (err == ErrResultLimit || err == ErrBusy)) {
				t.Fatal(err, reply)
			}
		})
	}
}
