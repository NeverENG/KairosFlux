package a2a

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"
)

func TestLimitCancellation(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	entered := make(chan struct{}, 1)
	s := Skill{Run: func(ctx context.Context, _ json.RawMessage) (any, error) {
		entered <- struct{}{}
		<-ctx.Done()
		return nil, ctx.Err()
	}}
	if _, err := Limit(s, 0); err == nil {
		t.Fatal("accepted zero capacity")
	}
	s, err := Limit(s, 1)
	if err != nil {
		t.Fatal(err)
	}
	for range 2 {
		child, stop := context.WithCancel(ctx)
		done := make(chan error, 1)
		go func() {
			_, err := s.Run(child, nil)
			done <- err
		}()
		select {
		case <-entered:
		case <-ctx.Done():
			stop()
			t.Fatal(ctx.Err())
		}
		if _, err := s.Run(ctx, nil); !errors.Is(err, ErrBusy) {
			stop()
			t.Fatal(err)
		}
		stop()
		if err := <-done; !errors.Is(err, context.Canceled) {
			t.Fatal(err)
		}
		if _, err := s.Run(child, nil); !errors.Is(err, context.Canceled) || len(entered) != 0 {
			t.Fatal("cancelled call entered skill", err)
		}
	}
}
