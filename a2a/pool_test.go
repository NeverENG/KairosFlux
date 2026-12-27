package a2a

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"net/http/httptrace"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestPooledClientQueueCancellation(t *testing.T) {
	entered, release := make(chan struct{}), make(chan struct{})
	var calls, dials atomic.Int64
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if calls.Add(1) == 1 {
			close(entered)
			<-release
		}
		w.Header().Set("Content-Type", "application/json")
		w.Write([]byte(`{"skills":[{"id":"read"}]}`))
	}))
	defer srv.Close()
	unblock := sync.OnceFunc(func() { close(release) })
	defer unblock()
	base := srv.Client().Transport.(*http.Transport)
	client, err := NewPooledClient(base, 1, 5*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer client.CloseIdleConnections()
	if client.Transport == base || base.MaxConnsPerHost != 0 {
		t.Fatal("mutated base")
	}
	ctx := httptrace.WithClientTrace(t.Context(), &httptrace.ClientTrace{ConnectStart: func(_, _ string) { dials.Add(1) }})
	request := func(ctx context.Context) error {
		_, err := Discover(ctx, client, srv.URL)
		return err
	}
	first := make(chan error, 1)
	go func() { first <- request(ctx) }()
	select {
	case <-entered:
	case err := <-first:
		t.Fatalf("first request returned early: %v", err)
	}
	queued, cancel := context.WithCancel(ctx)
	defer cancel()
	waiting := make(chan struct{})
	queued = httptrace.WithClientTrace(queued, &httptrace.ClientTrace{GetConn: func(string) { close(waiting) }})
	second := make(chan error, 1)
	go func() { second <- request(queued) }()
	select {
	case <-waiting:
	case err := <-second:
		t.Fatalf("second request returned early: %v", err)
	}
	cancel()
	if err := <-second; !errors.Is(err, context.Canceled) {
		t.Fatalf("queued call: %v", err)
	}
	unblock()
	if err := <-first; err != nil {
		t.Fatal(err)
	}
	if err := request(ctx); err != nil {
		t.Fatal(err)
	}
	if calls.Load() != 2 || dials.Load() != 1 {
		t.Fatalf("calls=%d dials=%d", calls.Load(), dials.Load())
	}
	client.CloseIdleConnections()
	if err := request(ctx); err != nil {
		t.Fatal(err)
	}
	if dials.Load() != 2 {
		t.Fatal("idle connection retained")
	}
}

func TestPooledClientInvalidOptions(t *testing.T) {
	for _, tc := range []struct {
		tr      *http.Transport
		n       int
		timeout time.Duration
	}{
		{nil, 1, time.Second}, {&http.Transport{}, 0, time.Second}, {&http.Transport{}, 1, 0},
	} {
		if _, err := NewPooledClient(tc.tr, tc.n, tc.timeout); !errors.Is(err, ErrInvalidInput) {
			t.Fatal(err)
		}
	}
}
