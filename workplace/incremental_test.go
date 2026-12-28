package workplace_test

import (
	"context"
	"errors"
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	kf "github.com/ChronoBrew/KairosFlux"
	"github.com/ChronoBrew/KairosFlux/belief"
	"github.com/ChronoBrew/KairosFlux/evidence"
	"github.com/ChronoBrew/KairosFlux/internal/maintenance"
	"github.com/ChronoBrew/KairosFlux/semantic"
	"github.com/ChronoBrew/KairosFlux/workplace"
)

type scanCounter struct {
	*kf.Engine
	scans   atomic.Int64
	stalled func()
}

func (d *scanCounter) ArchiveMaintenance(a maintenance.Access, scope string) *maintenance.Port {
	p := d.Engine.ArchiveMaintenance(a, scope)
	scan := p.Scan
	p.Scan = func(l, h []byte, visit func([]byte, []byte) bool) error {
		d.scans.Add(1)
		if d.stalled != nil {
			d.stalled()
		}
		return scan(l, h, visit)
	}
	return p
}

func TestIncrementalReachability(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 60*time.Second)
	defer cancel()
	idx, err := workplace.NewIndex(semantic.KV(), "signals")
	if err != nil {
		t.Fatal(err)
	}
	engine, err := kf.NewEmbedded(kf.Options{DataDir: t.TempDir(), Projection: idx.Projection(), MemTableMaxInflightBytes: 64 << 10})
	if err != nil {
		t.Fatal(err)
	}
	defer engine.Close()
	db := &scanCounter{Engine: engine}
	w, err := workplace.Create(ctx, db, "signals")
	if err != nil {
		t.Fatal(err)
	}
	other, err := workplace.Open(ctx, db, "signals")
	if err != nil {
		t.Fatal(err)
	}
	src, err := w.Source("signals")
	if err != nil {
		t.Fatal(err)
	}
	write := func(key string, n uint64, value string) error {
		_, ok, err := src.PutVersionedIf(key, n, []byte(value), 1, "test", 1)
		if err != nil {
			return err
		}
		if !ok {
			return errors.New("write conflict")
		}
		return nil
	}
	var target string
	for i := range 512 {
		key := fmt.Sprintf("signal/%d", i)
		if !belief.ValidationKey(key) {
			target = key
		}
		if err := write(key, 0, fmt.Sprint(i)); err != nil {
			t.Fatal(err)
		}
	}
	p := workplace.Plan{CatalogName: "model", Domain: "signals", Scope: evidence.Scope{Name: "window", Until: 10}, MinDistinct: 2, Limit: 1024}
	stop := errors.New("done")
	policy := workplace.Retention{KeepLast: 2}
	err = idx.Follow(ctx, w, p, func(ctx context.Context, u workplace.Update) error {
		n := u.Generation
		if n == 1 {
			policy.Snapshots = []string{u.Snapshot.ID()}
		}
		// Let two publications accumulate between passes.
		if n == 2 || n == 5 {
			return write(target, n, fmt.Sprint(1000+n))
		}
		preview := policy
		preview.DryRun = true
		full, err := other.CompactSemantic(ctx, preview)
		if err != nil {
			return err
		}
		db.scans.Store(0)
		actual, err := other.CompactSemantic(ctx, policy)
		if err != nil {
			return err
		}
		if actual.Live != full.Live || actual.Retained != full.Retained || actual.Retired != full.Reclaimable || actual.RetiredBytes != full.ReclaimableBytes {
			return fmt.Errorf("generation %d full=%+v incremental=%+v", n, full, actual)
		}
		if n > 1 && (!actual.Incremental || db.scans.Load() != 0) {
			return fmt.Errorf("unexpected scan %+v", actual)
		}
		t.Logf("generation=%d scans=%d live=%d retired=%d edges=%d", n, db.scans.Load(), actual.Live, actual.Retired, actual.Edges)
		if n == 7 {
			return stop
		}
		return write(target, n, fmt.Sprint(1000+n))
	})
	if err != stop {
		t.Fatal(err)
	}
	if _, err := idx.OpenCatalogGeneration(ctx, w, p, 1); err != nil {
		t.Fatal(err)
	}
	if _, err := idx.OpenCatalogGeneration(ctx, w, p, 4); !errors.Is(err, workplace.ErrCatalogRetired) {
		t.Fatal(err)
	}
	// Block physical inventory to prove that readers don't queue behind it.
	entered, release := make(chan struct{}, 1), make(chan struct{})
	db.stalled = func() {
		select {
		case entered <- struct{}{}:
		default:
		}
		select {
		case <-release:
		case <-ctx.Done():
		}
	}
	done := make(chan error, 1)
	go func() { _, err := w.CompactSemantic(ctx, workplace.Retention{DryRun: true}); done <- err }()
	select {
	case <-entered:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	read := make(chan error, 1)
	go func() { _, _, err := idx.ReadCatalog(ctx, other, p); read <- err }()
	select {
	case err := <-read:
		close(release)
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(3 * time.Second):
		close(release)
		t.Fatal("inventory blocked catalog reader")
	}
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	db.stalled = nil
	start := time.Now()
	for range 100 {
		r, err := w.CompactSemantic(ctx, policy)
		if err != nil || !r.Incremental || r.Edges != 0 || r.Retired != 0 {
			t.Fatal(r, err)
		}
	}
	incremental := time.Since(start) / 100
	policy.DryRun = true
	start = time.Now()
	for range 10 {
		if _, err := w.CompactSemantic(ctx, policy); err != nil {
			t.Fatal(err)
		}
	}
	t.Logf("unchanged pass: incremental=%s full=%s", incremental, time.Since(start)/10)
}
