package a2a

import (
	"context"
	"net/http"
	"net/http/httptest"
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
