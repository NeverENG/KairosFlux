package semantic_test

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"os"
	"os/exec"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	kf "github.com/ChronoBrew/KairosFlux"
	"github.com/ChronoBrew/KairosFlux/evidence"
	"github.com/ChronoBrew/KairosFlux/profile/attribution"
	"github.com/ChronoBrew/KairosFlux/semantic"
	"github.com/ChronoBrew/KairosFlux/skills/changes"
)

// The journal deliberately hides ArchiveConcurrency, making writes serial.
type serialInbox struct{ attribution.Journal }

var errStaging = errors.New("interrupted before publishing inbox manifest")

type interruptInbox struct {
	serialInbox
	blocks int
}

func (i *interruptInbox) PutVersionedIf(key string, n uint64, p []byte, ts int64, source string, schema uint32) (uint64, bool, error) {
	if strings.Count(key, ":") == 3 {
		return 0, false, errStaging
	}
	i.blocks++
	return i.Journal.PutVersionedIf(key, n, p, ts, source, schema)
}

type damagedInbox struct{ serialInbox }

func (i damagedInbox) GetVersion(key string, n uint64) (evidence.Version, bool, error) {
	v, ok, err := i.Journal.GetVersion(key, n)
	if ok && strings.Count(key, ":") == 4 {
		v.Payload = []byte("damaged")
	}
	return v, ok, err
}

func TestAttributionInbox(t *testing.T) {
	ctx := t.Context()
	const total = 768
	f := prepareObjectDeliveries(t, 3, false, total/48)
	reader := f.feed.BindRecent(ctx, f.binding, f.rules...)
	s := changesServer(t, reader, remoteSub, total)
	opts := kf.Options{DataDir: t.TempDir()}
	db, err := kf.NewEmbedded(opts)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if db != nil {
			if err := db.Close(); err != nil {
				t.Error(err)
			}
		}
	}()
	reopen := func() {
		if err := db.Close(); err != nil {
			t.Fatal(err)
		}
		db, err = kf.Open(opts)
		if err != nil {
			t.Fatal(err)
		}
	}
	interrupted := &interruptInbox{serialInbox: serialInbox{db}}
	box := changes.Inbox{Store: interrupted, Subscription: remoteSub}
	receive := func() (*changes.Stored, error) { return box.Receive(ctx, s.Client(), s.URL, total) }
	if d, err := receive(); d != nil || !errors.Is(err, errStaging) || interrupted.blocks != 3 {
		t.Fatal(d, err, interrupted.blocks)
	}
	reopen()
	box.Store = db
	if n, err := box.Head(ctx); err != nil || n != 0 {
		t.Fatal(n, err)
	}
	if _, err := box.Replay(ctx, 1, func(changes.Change) error { t.Fatal("uncommitted change"); return nil }); !errors.Is(err, attribution.ErrFeed) {
		t.Fatal(err)
	}
	if hit, id, err := box.Lookup(ctx, 1, "unpublished"); hit != nil || id != "" || !errors.Is(err, attribution.ErrFeed) {
		t.Fatal("unpublished lookup", hit, id, err)
	}
	// Restart after publication but before remote Ack. Two competing readers
	// must both recover the same batch, with only one cursor advancement.
	first, err := receive()
	if err != nil || first == nil || first.Sequence != 1 {
		t.Fatal(first, err)
	}
	reopen()
	box.Store = db
	var expected []changes.Batch
	for n := uint64(1); n <= 3; n++ {
		want, err := changes.NextPaged(ctx, s.Client(), s.URL, remoteSub, total)
		if err != nil || want == nil {
			t.Fatal(err)
		}
		expected = append(expected, want.Batch)
		stored, err := receive()
		if err != nil || stored == nil || stored.Sequence != n || stored.Checkpoint != want.Checkpoint || stored.Total != total {
			t.Fatal(stored, err)
		}
		if ok, err := stored.Ack(ctx); err != nil || !ok {
			t.Fatal(ok, err)
		}
		if n == 1 {
			if ok, err := first.Ack(ctx); err != nil || ok {
				t.Fatal(ok, err)
			}
		}
	}
	if d, err := receive(); err != nil || d != nil {
		t.Fatal(d, err)
	}
	reopen()
	box.Store = db
	if n, err := box.Head(ctx); err != nil || n != 3 {
		t.Fatal(n, err)
	}
	for _, want := range expected {
		var got []changes.Change
		id, err := box.Replay(ctx, want.Sequence, func(c changes.Change) error { got = append(got, c); return nil })
		if err != nil || id != want.Checkpoint || !slices.Equal(got, want.Changes) {
			t.Fatal(want.Sequence, id, err, len(got))
		}
		// Verify both sides of every block boundary, including the
		// withdrawal and reinstatement after reopening the local store.
		for _, j := range []int{0, 255, 256, 511, 512, total - 1} {
			c := want.Changes[j]
			hit, checkpoint, err := box.Lookup(ctx, want.Sequence, c.Alias)
			if err != nil || checkpoint != id || hit == nil || *hit != c {
				t.Fatal(want.Sequence, j, hit, checkpoint, err)
			}
		}
	}
	cancelCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	visited := 0
	if _, err := box.Replay(cancelCtx, 2, func(c changes.Change) error { visited++; cancel(); return nil }); !errors.Is(err, context.Canceled) || visited != 1 {
		t.Fatal(err, visited)
	}
	if hit, id, err := box.Lookup(cancelCtx, 1, "canceled"); hit != nil || id != "" || !errors.Is(err, context.Canceled) {
		t.Fatal(hit, id, err)
	}
	box.Store = damagedInbox{serialInbox{db}}
	if hit, id, err := box.Lookup(ctx, 3, expected[2].Changes[0].Alias); hit != nil || id != "" || err == nil {
		t.Fatal("corrupt lookup", hit, id, err)
	}
	if _, err := box.Replay(ctx, 3, func(changes.Change) error { t.Fatal("corrupt change"); return nil }); err == nil {
		t.Fatal("corruption accepted")
	}
}

// Compare identical durable ingestion with or without grouped block writes.
// All consumers share one local database, with separate subscription keys.
func BenchmarkAttributionInbox(b *testing.B) {
	const total, waves = 12288, 3
	f := prepareObjectDeliveries(b, waves, false, total/48)
	for _, mode := range []string{"serial", "grouped"} {
		for _, n := range []int{1, 4} {
			b.Run(fmt.Sprintf("%s/consumers=%d", mode, n), func(b *testing.B) {
				if b.N != 1 {
					b.Fatal("use -benchtime=1x")
				}
				db, err := kf.NewEmbedded(kf.Options{DataDir: b.TempDir()})
				if err != nil {
					b.Fatal(err)
				}
				defer func() {
					if err := db.Close(); err != nil {
						b.Error(err)
					}
				}()
				var store attribution.Journal = db
				if mode == "serial" {
					store = serialInbox{db}
				}
				ctx := b.Context()
				reader := f.feed.BindRecent(ctx, f.binding, f.rules...)
				lat := make([]time.Duration, n*waves)
				start := make(chan struct{})
				var wg sync.WaitGroup
				for j := range n {
					name := fmt.Sprintf("agent/%d/%d/%d", len(mode), n, j)
					s := changesServer(b, reader, name, total)
					box := changes.Inbox{Store: store, Subscription: name}
					client := &http.Client{Transport: s.Client().Transport, Timeout: 30 * time.Second}
					wg.Go(func() {
						<-start
						original := make([]changes.Change, 0, total)
						var initial string
						for k := range waves {
							since := time.Now()
							d, err := box.Receive(ctx, client, s.URL, total)
							if err != nil || d == nil || d.Total != total || d.Sequence != uint64(k+1) {
								b.Error(name, k, d, err)
								return
							}
							count := 0
							id, err := box.Replay(ctx, d.Sequence, func(c changes.Change) error {
								if k == 0 {
									if c.State != semantic.Corroborated || c.Proof == "" {
										return errors.New("initial proof")
									}
									original = append(original, c)
								} else if count >= len(original) || k == 1 && (c.State != semantic.Pending || c.Alias != original[count].Alias || c.Withdrawn != original[count].Proof) || k == 2 && c != original[count] {
									return errors.New("unexpected change")
								}
								count++
								return nil
							})
							if err != nil || count != total || id != d.Checkpoint || k == 2 && initial != id {
								b.Error(name, k, err, count)
								return
							}
							if k == 0 {
								initial = id
							}
							if ok, err := d.Ack(ctx); err != nil || !ok {
								b.Error(ok, err)
								return
							}
							lat[j*waves+k] = time.Since(since)
						}
					})
				}
				b.ReportAllocs()
				b.ResetTimer()
				close(start)
				wg.Wait()
				b.StopTimer()
				slices.Sort(lat)
				b.ReportMetric(float64(len(lat)*total)/b.Elapsed().Seconds(), "changes/s")
				for _, p := range []int{50, 95, 99} {
					b.ReportMetric(float64(lat[(len(lat)*p-1)/100])/1e6, fmt.Sprintf("p%d-ms", p))
				}
			})
		}
	}
}

// Abrupt process exit bypasses Engine.Close. First stop after the local
// publication but before Ack, then stop after the withdrawal blocks have
// synced but before their manifest exists. Replace the HTTP handler each time.
func TestInboxWALRecovery(t *testing.T) {
	const total = 768
	ctx := t.Context()
	if phase := os.Getenv("KF_INBOX_CRASH_PHASE"); phase != "" {
		db, err := kf.NewEmbedded(kf.Options{DataDir: os.Getenv("KF_INBOX_DIR")})
		if err != nil {
			t.Fatal(err)
		}
		box := changes.Inbox{Store: db, Subscription: remoteSub}
		client := &http.Client{Timeout: 10 * time.Second}
		d, err := box.Receive(ctx, client, os.Getenv("KF_INBOX_URL"), total)
		if err != nil || d == nil || d.Sequence != 1 || d.Total != total {
			t.Fatal(d, err)
		}
		if phase == "published" {
			os.Exit(77)
		}
		if ok, err := d.Ack(ctx); !ok || err != nil {
			t.Fatal(ok, err)
		}
		hold := &interruptInbox{serialInbox: serialInbox{db}}
		box.Store = hold
		if d, err := box.Receive(ctx, client, os.Getenv("KF_INBOX_URL"), total); d != nil || !errors.Is(err, errStaging) || hold.blocks != 3 {
			t.Fatal(d, err, hold.blocks)
		}
		os.Exit(78)
	}
	f := prepareObjectDeliveries(t, 2, false, total/48)
	reader := f.feed.BindRecent(ctx, f.binding, f.rules...)
	dir := t.TempDir()
	for j, phase := range []string{"published", "staged"} {
		srv := changesServer(t, reader, remoteSub, total)
		cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestInboxWALRecovery$", "-test.timeout=45s")
		cmd.Env = append(os.Environ(), "KF_INBOX_CRASH_PHASE="+phase, "KF_INBOX_DIR="+dir, "KF_INBOX_URL="+srv.URL)
		out, err := cmd.CombinedOutput()
		srv.Close()
		var exit *exec.ExitError
		if !errors.As(err, &exit) || exit.ExitCode() != 77+j {
			t.Fatalf("%s %v %s", phase, err, out)
		}
	}
	db, err := kf.Open(kf.Options{DataDir: dir})
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := db.Close(); err != nil {
			t.Error(err)
		}
	}()
	box := changes.Inbox{Store: db, Subscription: remoteSub}
	if n, err := box.Head(ctx); n != 1 || err != nil {
		t.Fatal(n, err)
	}
	proofs := map[string]string{}
	if _, err := box.Replay(ctx, 1, func(c changes.Change) error { proofs[c.Alias] = c.Proof; return nil }); err != nil || len(proofs) != total {
		t.Fatal(err, len(proofs))
	}
	srv := changesServer(t, reader, remoteSub, total)
	d, err := box.Receive(ctx, srv.Client(), srv.URL, total)
	if err != nil || d == nil || d.Sequence != 2 || d.Total != total {
		t.Fatal(d, err)
	}
	if _, err := box.Replay(ctx, 2, func(c changes.Change) error {
		if c.Withdrawn == "" || proofs[c.Alias] != c.Withdrawn || c.State != semantic.Pending {
			return errors.New("unmatched withdrawal")
		}
		delete(proofs, c.Alias)
		return nil
	}); err != nil || len(proofs) != 0 {
		t.Fatal(err, len(proofs))
	}
	if ok, err := d.Ack(ctx); err != nil || !ok {
		t.Fatal(ok, err)
	}
	if d, err := box.Receive(ctx, srv.Client(), srv.URL, total); err != nil || d != nil {
		t.Fatal(d, err)
	}
}

type measuredInbox struct {
	serialInbox
	blocks int
}

func (i *measuredInbox) GetVersion(key string, n uint64) (evidence.Version, bool, error) {
	if strings.Count(key, ":") == 4 {
		i.blocks++
	}
	return i.Journal.GetVersion(key, n)
}

// Measure local historical questions against the same reopened subscriber.
// Build and HTTP delivery are outside the query timer.
func BenchmarkInboxAlias(b *testing.B) {
	const total = 12288
	ctx := b.Context()
	f := prepareObjectDeliveries(b, 3, false, total/48)
	reader := f.feed.BindRecent(ctx, f.binding, f.rules...)
	s := changesServer(b, reader, remoteSub, total)
	opts := kf.Options{DataDir: b.TempDir()}
	db, err := kf.NewEmbedded(opts)
	if err != nil {
		b.Fatal(err)
	}
	defer func() {
		if db != nil {
			if err := db.Close(); err != nil {
				b.Error(err)
			}
		}
	}()
	box := changes.Inbox{Store: db, Subscription: remoteSub}
	var expected []changes.Batch
	for n := range 3 {
		d, err := changes.NextPaged(ctx, s.Client(), s.URL, remoteSub, total)
		if err != nil || d == nil || len(d.Changes) != total {
			b.Fatal(n, err)
		}
		expected = append(expected, d.Batch)
		local, err := box.Receive(ctx, s.Client(), s.URL, total)
		if err != nil || local == nil || local.Sequence != uint64(n+1) {
			b.Fatal(n, err)
		}
		if ok, err := local.Ack(ctx); err != nil || !ok {
			b.Fatal(ok, err)
		}
	}
	if err := db.Close(); err != nil {
		b.Fatal(err)
	}
	db, err = kf.Open(opts)
	if err != nil {
		b.Fatal(err)
	}
	meter := &measuredInbox{serialInbox: serialInbox{db}}
	box.Store = meter
	for _, mode := range []string{"replay", "lookup"} {
		b.Run(mode, func(b *testing.B) {
			lat := make([]time.Duration, b.N)
			meter.blocks = 0
			b.ReportAllocs()
			b.ResetTimer()
			for j := range b.N {
				batch := expected[j%3]
				want := batch.Changes[(j*7919)%total]
				var got changes.Change
				var id string
				var err error
				before := meter.blocks
				start := time.Now()
				if mode == "lookup" {
					var hit *changes.Change
					hit, id, err = box.Lookup(ctx, batch.Sequence, want.Alias)
					if hit != nil {
						got = *hit
					}
				} else {
					id, err = box.Replay(ctx, batch.Sequence, func(c changes.Change) error {
						if c.Alias == want.Alias {
							got = c
						}
						return nil
					})
				}
				lat[j] = time.Since(start)
				if err != nil || got != want || id != batch.Checkpoint || mode == "lookup" && meter.blocks-before > 6 {
					b.Fatal(j, got, id, err, meter.blocks-before)
				}
			}
			b.StopTimer()
			b.ReportMetric(float64(meter.blocks)/float64(b.N), "blocks/op")
			b.ReportMetric(float64(b.N)/b.Elapsed().Seconds(), "queries/s")
			slices.Sort(lat)
			for _, p := range []int{50, 95, 99} {
				b.ReportMetric(float64(lat[(len(lat)*p-1)/100])/1e6, fmt.Sprintf("p%d-ms", p))
			}
		})
	}
}
