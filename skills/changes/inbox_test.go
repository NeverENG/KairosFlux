package changes

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"

	kf "github.com/ChronoBrew/KairosFlux"
	"github.com/ChronoBrew/KairosFlux/a2a"
	"github.com/ChronoBrew/KairosFlux/evidence"
	"github.com/ChronoBrew/KairosFlux/profile/attribution"
	"github.com/ChronoBrew/KairosFlux/semantic"
)

// Simulate a serial adapter that lends one buffer until its next read.
type scratchJournal struct {
	attribution.Journal
	buf []byte
}

func (j *scratchJournal) GetVersion(key string, seq uint64) (evidence.Version, bool, error) {
	v, ok, err := j.Journal.GetVersion(key, seq)
	clear(j.buf)
	j.buf = append(j.buf[:0], v.Payload...)
	v.Payload = j.buf
	return v, ok, err
}

// Vary the sender's transport boundaries without changing logical content.
// A malformed tail arrives only after one full group of local writes.
func TestInboxPublication(t *testing.T) {
	ctx := t.Context()
	db, err := kf.NewEmbedded(kf.Options{DataDir: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := db.Close(); err != nil {
			t.Error(err)
		}
	}()
	const name = "reminders"
	box := Inbox{Store: db, Subscription: name}
	const total = 4608
	// Nonuniform byte boundaries, JSON escapes, and non-ASCII identifiers.
	longAlias := func(j int) string {
		return fmt.Sprintf("部门/%03d/\"<%s>", j, strings.Repeat("甲", 900+j%4*600))
	}
	send := func(seq uint64, n, width int, fault string) (*Stored, error) {
		skill := a2a.Skill{ID: SkillID, Name: "test", Tags: []string{"test"}, Description: "inbox test", Run: func(_ context.Context, raw json.RawMessage) (any, error) {
			var q request
			if json.Unmarshal(raw, &q) != nil || q.Action != "page" {
				return nil, a2a.ErrInvalidInput
			}
			offset := 0
			if q.Continue != "" {
				var err error
				offset, err = strconv.Atoi(q.Continue)
				if err != nil || offset < 0 || offset >= n {
					return nil, a2a.ErrInvalidInput
				}
			}
			end := min(n, offset+width)
			b := Batch{Subscription: name, Sequence: seq, Checkpoint: strings.Repeat("a", 64), Changes: make([]Change, 0, end-offset)}
			for j := offset; j < end; j++ {
				c := Change{Alias: fmt.Sprintf("account/%05d", j), State: semantic.Pending}
				if fault == "wide" {
					c.Alias = longAlias(j)
				}
				if fault == "rewrite" && j == n-1 {
					c.State = semantic.Conflicting
				}
				b.Changes = append(b.Changes, c)
			}
			p := pageReply{response: response{Subscription: name, Batch: &b}, Position: &position{Offset: offset, Total: n}}
			if end < n {
				p.Continue = strconv.Itoa(end)
			} else if fault != "missing receipt" {
				p.Receipt = "done"
			}
			return p, nil
		}}
		h, err := a2a.NewHandler("http://localhost", "inbox", "test", skill)
		if err != nil {
			t.Fatal(err)
		}
		srv := httptest.NewServer(h)
		defer srv.Close()
		return box.Receive(ctx, srv.Client(), srv.URL, total)
	}
	if d, err := send(1, total, 256, "missing receipt"); d != nil || !errors.Is(err, attribution.ErrFeed) {
		t.Fatal(d, err)
	}
	if n, err := box.Head(ctx); n != 0 || err != nil {
		t.Fatal(n, err)
	}
	if d, err := send(2, 0, 256, ""); d != nil || !errors.Is(err, attribution.ErrFeed) {
		t.Fatal("gap", d, err)
	}
	for _, width := range []int{256, 137} {
		if d, err := send(1, total, width, ""); d == nil || err != nil || d.Total != total {
			t.Fatal(width, d, err)
		}
	}
	if d, err := send(1, total, 256, "rewrite"); d != nil || !errors.Is(err, attribution.ErrFeed) {
		t.Fatal("rewritten sequence", d, err)
	}
	if d, err := send(2, 0, 256, ""); d == nil || err != nil || d.Total != 0 {
		t.Fatal(d, err)
	}
	if n, err := box.Head(ctx); n != 2 || err != nil {
		t.Fatal(n, err)
	}
	if _, err := box.Replay(ctx, 2, func(Change) error { t.Fatal("nonempty"); return nil }); err != nil {
		t.Fatal(err)
	}
	// Block 9 is the first candidate. Its bytes must survive several
	// later probes into blocks strictly to its right.
	borrowed := Inbox{Store: &scratchJournal{Journal: db}, Subscription: name}
	for _, j := range []int{1, 255, 2305, 4300, 4607} {
		alias := fmt.Sprintf("account/%05d", j)
		hit, _, err := borrowed.Lookup(ctx, 1, alias)
		if err != nil || hit == nil || hit.Alias != alias || hit.State != semantic.Pending {
			t.Fatal("reused buffer", j, hit, err)
		}
	}
	for _, alias := range []string{"a", "account/00000+", "account/00255+", "account/04608"} {
		for _, seq := range []uint64{1, 2} {
			hit, id, err := box.Lookup(ctx, seq, alias)
			if err != nil || hit != nil || id != strings.Repeat("a", 64) {
				t.Fatal("missing change", seq, alias, hit, id, err)
			}
		}
	}
	for _, alias := range []string{"", "\xff"} {
		if hit, id, err := box.Lookup(ctx, 1, alias); hit != nil || id != "" || !errors.Is(err, a2a.ErrInvalidInput) {
			t.Fatal(hit, id, err)
		}
	}
	count := 0
	if _, err := box.Replay(ctx, 1, func(c Change) error {
		if c.Alias != fmt.Sprintf("account/%05d", count) || c.State != semantic.Pending {
			t.Fatal(count, c)
		}
		count++
		return nil
	}); err != nil || count != total {
		t.Fatal(count, err)
	}
	if d, err := send(3, 37, 5, "wide"); d == nil || err != nil {
		t.Fatal(d, err)
	}
	for j := range 37 {
		alias := longAlias(j)
		hit, _, err := box.Lookup(ctx, 3, alias)
		if err != nil || hit == nil || hit.Alias != alias || hit.State != semantic.Pending {
			t.Fatal("wide alias", j, err)
		}
	}
}
