package evidence_test

import (
	"context"
	"errors"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	kf "github.com/ChronoBrew/KairosFlux"
	"github.com/ChronoBrew/KairosFlux/evidence"
)

// Hold the first two independent writes at a barrier. The third block and
// the manifest must not start if the first group fails or is cancelled.
type heldArchive struct {
	evidence.Archive
	entered              chan struct{}
	release              chan struct{}
	calls, active, roots atomic.Int32
	fail                 error
}

func (*heldArchive) ArchiveConcurrency() int { return 2 }
func (a *heldArchive) PutVersionedIf(key string, seq uint64, data []byte, at int64, source string, schema uint32) (uint64, bool, error) {
	if strings.HasPrefix(key, "kf:evidence:v1:manifest:") {
		a.roots.Add(1)
	} else {
		n := a.calls.Add(1)
		a.active.Add(1)
		defer a.active.Add(-1)
		a.entered <- struct{}{}
		<-a.release
		if n == 1 && a.fail != nil {
			return 0, false, a.fail
		}
	}
	return a.Archive.PutVersionedIf(key, seq, data, at, source, schema)
}

func TestCaptureGroupPublication(t *testing.T) {
	for _, mode := range []string{"failure", "cancel"} {
		t.Run(mode, func(t *testing.T) {
			db, err := kf.NewEmbedded(kf.Options{DataDir: t.TempDir()})
			if err != nil {
				t.Fatal(err)
			}
			defer db.Close()
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			a := &heldArchive{Archive: db, entered: make(chan struct{}, 3), release: make(chan struct{})}
			want := context.Canceled
			if mode == "failure" {
				a.fail = errors.New("block write failed")
				want = a.fail
			}
			src := profileCut(3, 1)
			scope := evidence.Scope{Name: "profiles", Until: 10}
			done := make(chan error, 1)
			go func() {
				snap, err := evidence.Capture(ctx, a, scope, src)
				if snap != nil {
					err = errors.New("premature publication")
				}
				done <- err
			}()
			for range 2 {
				select {
				case <-a.entered:
				case <-time.After(3 * time.Second):
					cancel()
					close(a.release)
					<-done
					t.Fatal("independent blocks did not run concurrently")
				}
			}
			if mode == "cancel" {
				cancel()
			}
			close(a.release)
			if err := <-done; !errors.Is(err, want) || a.calls.Load() != 2 || a.active.Load() != 0 || a.roots.Load() != 0 {
				t.Fatalf("err=%v calls=%d active=%d manifests=%d", err, a.calls.Load(), a.active.Load(), a.roots.Load())
			}
			// A partial group may already have durable blocks. Retry must reuse them.
			snap, err := evidence.Capture(t.Context(), db, scope, src)
			if err != nil {
				t.Fatal(err)
			}
			restored, err := evidence.Open(t.Context(), db, snap.ID())
			if err != nil || len(restored.Sources()["profiles"].Keys()) != 3 {
				t.Fatal("retry lost evidence", err)
			}
		})
	}
}

// Embedding only Archive keeps the destination serial, even if the underlying
// engine supports group commit. Existing adapters can own unsynchronized state.
type serialArchive struct {
	evidence.Archive
	keys []string
}

func (a *serialArchive) PutVersionedIf(key string, seq uint64, data []byte, at int64, source string, schema uint32) (uint64, bool, error) {
	a.keys = append(a.keys, key)
	return a.Archive.PutVersionedIf(key, seq, data, at, source, schema)
}

func TestCaptureArchiveCompatibility(t *testing.T) {
	db, err := kf.NewEmbedded(kf.Options{DataDir: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	a := &serialArchive{Archive: db}
	src := profileCut(17, 1)
	scope := evidence.Scope{Name: "profiles", Until: 10}
	snap, err := evidence.Capture(t.Context(), a, scope, src)
	if err != nil {
		t.Fatal(err)
	}
	if len(a.keys) != 18 || a.keys[17] != "kf:evidence:v1:manifest:"+snap.ID() {
		t.Fatal("manifest order", a.keys)
	}
	for i, r := range src.Refs {
		if a.keys[i] != "kf:evidence:v1:block:"+r.PayloadHash {
			t.Fatal("block order", i)
		}
	}
	again, err := evidence.Capture(t.Context(), db, scope, src)
	if err != nil || again.ID() != snap.ID() {
		t.Fatal("grouping changed snapshot identity", err)
	}
}
