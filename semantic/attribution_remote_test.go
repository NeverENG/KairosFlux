package semantic_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"slices"
	"sync"
	"testing"
	"time"

	kf "github.com/ChronoBrew/KairosFlux"
	"github.com/ChronoBrew/KairosFlux/a2a"
	"github.com/ChronoBrew/KairosFlux/profile"
	"github.com/ChronoBrew/KairosFlux/profile/attribution"
	"github.com/ChronoBrew/KairosFlux/semantic"
	"github.com/ChronoBrew/KairosFlux/skills/changes"
)

func remoteFeed(t testing.TB, access context.Context, waves int) *attribution.FeedReader {
	setup := prepareDeliveries(t, waves, false)
	return setup.feed.BindRecent(access, setup.binding, setup.rules...)
}

func changesServer(t testing.TB, r *attribution.FeedReader, name string, max int) *httptest.Server {
	t.Helper()
	skill, err := changes.Skill(r, name, max)
	if err != nil {
		t.Fatal(err)
	}
	h, err := a2a.NewHandler("http://localhost", "billing", "changes", skill)
	if err != nil {
		t.Fatal(err)
	}
	srv := httptest.NewServer(h)
	srv.Client().Timeout = 10 * time.Second
	t.Cleanup(srv.Close)
	return srv
}

const remoteSub = "store/reminders"

// A second process receives only the address of the skill and its own
// database path. The provider's journal and evidence stores stay local.
func TestRemoteAttribution(t *testing.T) {
	if os.Getenv("KF_TEST_REMOTE_CONSUMER") == "1" {
		consumeRemote(t)
		return
	}
	r := remoteFeed(t, t.Context(), 3)
	dir := t.TempDir()
	for _, phase := range []string{"interrupt", "resume"} {
		srv := changesServer(t, r, remoteSub, 48)
		cmd := exec.CommandContext(t.Context(), os.Args[0], "-test.run=^TestRemoteAttribution$", "-test.v", "-test.timeout=45s")
		cmd.Env = append(os.Environ(), "KF_TEST_REMOTE_CONSUMER=1", "KF_TEST_PHASE="+phase, "KF_TEST_CONSUMER_DB="+dir, "KF_TEST_FEED_URL="+srv.URL)
		out, err := cmd.CombinedOutput()
		srv.Close()
		if err != nil || !bytes.Contains(out, []byte("consumer="+phase)) {
			t.Fatalf("%v\n%s", err, out)
		}
		for line := range bytes.Lines(out) {
			if bytes.Contains(line, []byte("consumer=")) {
				t.Log(string(line))
			}
		}
	}
}

func consumeRemote(t *testing.T) {
	ctx := t.Context()
	phase := os.Getenv("KF_TEST_PHASE")
	url := os.Getenv("KF_TEST_FEED_URL")
	opts := kf.Options{DataDir: os.Getenv("KF_TEST_CONSUMER_DB")}
	open := kf.NewEmbedded
	seq, end := uint64(1), uint64(2)
	if phase == "resume" {
		open = kf.Open
		seq, end = 2, 3
	}
	db, err := open(opts)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := db.Close(); err != nil {
			t.Error(err)
		}
	}()
	client := &http.Client{Timeout: 5 * time.Second}
	defer client.CloseIdleConnections()
	skills, err := a2a.Discover(ctx, client, url)
	if err != nil || len(skills) != 1 || skills[0].ID != changes.SkillID {
		t.Fatal(skills, err)
	}
	first := func() changes.Batch {
		v, ok, err := db.GetVersion(remoteSub, 1)
		var b changes.Batch
		if err != nil || !ok || json.Unmarshal(v.Payload, &b) != nil || len(b.Changes) != 48 {
			t.Fatal(ok, err)
		}
		return b
	}
	for ; seq <= end; seq++ {
		d, err := changes.Next(ctx, client, url, remoteSub)
		if err != nil || d == nil || d.Sequence != seq || len(d.Changes) != 48 || d.Changes[0].Alias != "payer/0" {
			t.Fatal(seq, d, err)
		}
		switch seq {
		case 1:
			if d.Changes[0].Value != profile.True {
				t.Fatal(d.Changes[0])
			}
		case 2:
			original := first()
			for i, c := range d.Changes {
				if c.Alias != original.Changes[i].Alias || c.State != semantic.Pending || c.Withdrawn != original.Changes[i].Proof || c.Value != "" {
					t.Fatal(i, c)
				}
			}
		case 3:
			if d.Checkpoint != first().Checkpoint || d.Changes[0].Value != profile.True {
				t.Fatal("restoration missing")
			}
		}
		// One conditional append is the entire downstream effect. Replaying
		// an already durable withdrawal must compare equal before confirming.
		raw, err := json.Marshal(d.Batch)
		if err != nil {
			t.Fatal(err)
		}
		n, wrote, err := db.PutVersionedIf(remoteSub, seq-1, raw, int64(seq), "consumer", 1)
		duplicate := phase == "resume" && seq == 2
		if err != nil || wrote == duplicate || wrote && n != seq {
			t.Fatal(n, wrote, err)
		}
		v, ok, err := db.GetVersion(remoteSub, seq)
		if err != nil || !ok || !bytes.Equal(v.Payload, raw) {
			t.Fatal("different replay", seq, err)
		}
		if phase == "interrupt" && seq == 2 {
			break
		}
		if ok, err := d.Ack(ctx); err != nil || !ok {
			t.Fatal(seq, ok, err)
		}
	}
	if phase == "resume" {
		if d, err := changes.Next(ctx, client, url, remoteSub); err != nil || d != nil {
			t.Fatal(d, err)
		}
	}
	t.Logf("consumer=%s durable=%d", phase, end)
}

// Simulate a response lost after the handler has advanced the cursor.
type loseConfirmation struct{ http.RoundTripper }

func (l loseConfirmation) RoundTrip(req *http.Request) (*http.Response, error) {
	res, err := l.RoundTripper.RoundTrip(req)
	if err != nil {
		return nil, err
	}
	defer res.Body.Close()
	if _, err := io.Copy(io.Discard, res.Body); err != nil {
		return nil, err
	}
	return nil, io.ErrUnexpectedEOF
}

func TestRemoteAttributionScope(t *testing.T) {
	access, revoke := context.WithCancel(t.Context())
	defer revoke()
	r := remoteFeed(t, access, 3)
	limited := changesServer(t, r, remoteSub, 47)
	ctx := t.Context()
	if d, err := changes.Next(ctx, limited.Client(), limited.URL, remoteSub); d != nil || !errors.Is(err, a2a.ErrResultLimit) {
		t.Fatal(d, err)
	}
	s := changesServer(t, r, remoteSub, 48)
	other := changesServer(t, r, "other", 48)
	for _, in := range []any{
		map[string]any{"subscription": "other", "action": "next"},
		map[string]any{"subscription": remoteSub, "action": "ack", "sequence": 3},
		map[string]any{"subscription": remoteSub, "action": "next", "consumer": "other"},
	} {
		if err := a2a.Call(ctx, s.Client(), s.URL, changes.SkillID, in, &struct{}{}); err == nil {
			t.Fatal(in)
		}
	}
	read := func(server *httptest.Server, name string, seq uint64) *changes.Delivery {
		d, err := changes.Next(ctx, server.Client(), server.URL, name)
		if err != nil || d == nil || d.Sequence != seq {
			t.Fatal(name, seq, d, err)
		}
		return d
	}
	first := read(s, remoteSub, 1)
	retry := read(s, remoteSub, 1)
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	if ok, err := first.Ack(canceled); ok || !errors.Is(err, context.Canceled) {
		t.Fatal(ok, err)
	}
	raceCAS(t, func() (bool, error) { return first.Ack(ctx) })
	second := read(s, remoteSub, 2)
	if ok, err := retry.Ack(ctx); err != nil || ok {
		t.Fatal(ok, err)
	}
	tr := s.Client().Transport
	s.Client().Transport = loseConfirmation{tr}
	if ok, err := second.Ack(ctx); ok || !errors.Is(err, io.ErrUnexpectedEOF) {
		t.Fatal(ok, err)
	}
	s.Client().Transport = tr
	if ok, err := second.Ack(ctx); err != nil || ok {
		t.Fatal(ok, err)
	}
	restored := read(s, remoteSub, 3)
	if ok, err := first.Ack(ctx); err != nil || ok {
		t.Fatal("late acknowledgement", ok, err)
	}
	if first.Checkpoint != restored.Checkpoint {
		t.Fatal("missing repeated version")
	}
	independent := read(other, "other", 1)
	revoke()
	if ok, err := independent.Ack(ctx); ok || err == nil {
		t.Fatal("revoked", ok, err)
	}
	if d, err := changes.Next(ctx, s.Client(), s.URL, remoteSub); d != nil || err == nil {
		t.Fatal("revoked", d, err)
	}
}

// Compare complete handoffs, including cursor writes. The subprocess test
// separately covers a consumer's durable effect, excluded from this timer.
func BenchmarkRemoteAttribution(b *testing.B)              { benchmarkRemote(b, false, false) }
func BenchmarkRemoteRecentAttribution(b *testing.B)        { benchmarkRemote(b, true, false) }
func BenchmarkRemoteReissueAttribution(b *testing.B)       { benchmarkRemote(b, false, true) }
func BenchmarkRemoteRecentReissueAttribution(b *testing.B) { benchmarkRemote(b, true, true) }

func benchmarkRemote(b *testing.B, recent, reissue bool) {
	const waves = 16
	ctx := b.Context()
	setup := prepareDeliveries(b, waves, reissue)
	bind := setup.feed.Bind
	if recent {
		bind = setup.feed.BindRecent
	}
	for _, transport := range []string{"local", "http"} {
		for _, n := range []int{1, 8, 32} {
			b.Run(fmt.Sprintf("%s/%d", transport, n), func(b *testing.B) {
				if b.N != 1 {
					b.Fatal("use -benchtime=1x")
				}
				// Start with a cold reader for each transport and concurrency level.
				reader := bind(b.Context(), setup.binding, setup.rules...)
				setup.journal.reads.Store(0)
				lat := make([]time.Duration, n*waves)
				var wg sync.WaitGroup
				start := make(chan struct{})
				for j := range n {
					name := fmt.Sprintf("%s/%d/%d", transport, n, j)
					var s *httptest.Server
					if transport == "http" {
						s = changesServer(b, reader, name, 48)
					}
					wg.Go(func() {
						var proofs [48]string
						<-start
						for i := range waves {
							begin := time.Now()
							var ack func(context.Context) (bool, error)
							var fields [48]changes.Change
							count := 48
							if reissue && i > 0 {
								count = 1
							}
							if s != nil {
								d, err := changes.Next(ctx, s.Client(), s.URL, name)
								if err != nil || d == nil || d.Sequence != uint64(i+1) || len(d.Changes) != count {
									b.Error(name, i, err)
									return
								}
								copy(fields[:], d.Changes)
								ack = d.Ack
							} else {
								d, err := reader.Next(ctx, name)
								if err != nil || d == nil || d.Sequence() != uint64(i+1) || len(d.Changed) != count {
									b.Error(name, i, err)
									return
								}
								for k, alias := range d.Changed {
									field := func(key string) string { raw, _ := d.Tracker.Graph().Projected(alias, key); return string(raw) }
									fields[k] = changes.Change{Alias: alias, State: semantic.IdentityState(field("state")), Value: profile.Truth(field("value")), Complete: field("complete") == "true", Proof: field("proof"), Withdrawn: d.Withdrawn[alias]}
								}
								ack = d.Ack
							}
							for k, c := range fields[:count] {
								if reissue && k == 0 && c.Proof != setup.proofs[i] {
									b.Error("wrong proof", name, i)
									return
								}
								if reissue || i%2 == 0 {
									if c.State != semantic.Corroborated || c.Proof == "" || c.Withdrawn != "" || k == 0 && (c.Alias != "payer/0" || c.Value != profile.True) {
										b.Error(name, i, c)
										return
									}
									proofs[k] = c.Proof
								} else if c.State != semantic.Pending || c.Withdrawn != proofs[k] || c.Proof != "" || c.Value != "" {
									b.Error(name, i, c)
									return
								}
							}
							if ok, err := ack(ctx); !ok || err != nil {
								b.Error(name, i, ok, err)
								return
							}
							lat[j*waves+i] = time.Since(begin)
						}
					})
				}
				b.ReportAllocs()
				b.ResetTimer()
				close(start)
				wg.Wait()
				b.StopTimer()
				b.ReportMetric(float64(setup.journal.reads.Load()), "manifests")
				slices.Sort(lat)
				for _, p := range []int{50, 95, 99} {
					b.ReportMetric(float64(lat[(len(lat)*p-1)/100])/1e6, fmt.Sprintf("p%d-ms", p))
				}
				b.ReportMetric(float64(len(lat))/b.Elapsed().Seconds(), "deliveries/s")
			})
		}
	}
}
