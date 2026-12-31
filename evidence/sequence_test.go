package evidence_test

import (
	"context"
	"errors"
	"strings"
	"testing"

	kf "github.com/ChronoBrew/KairosFlux"
	"github.com/ChronoBrew/KairosFlux/evidence"
)

type sequenceReader struct {
	evidence.Reader
	blocks, manifests int
	corrupt           string
}

func (r *sequenceReader) GetVersion(key string, seq uint64) (evidence.Version, bool, error) {
	if strings.Contains(key, ":block:") {
		r.blocks++
	} else {
		r.manifests++
	}
	v, ok, err := r.Reader.GetVersion(key, seq)
	if r.corrupt != "" && strings.HasSuffix(key, r.corrupt) {
		v.Payload = []byte("corrupt")
	}
	return v, ok, err
}

func TestOpenSequence(t *testing.T) {
	db, err := kf.NewEmbedded(kf.Options{DataDir: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ctx := t.Context()
	capture := func(key, value string) *evidence.Snapshot {
		t.Helper()
		data := []byte(value)
		seq, err := db.PutVersioned(key, data, 1, "test", 1)
		if err != nil {
			t.Fatal(err)
		}
		cut := evidence.Cut{Name: "source", Position: "1", Complete: true, Refs: []evidence.Ref{evidence.Pin(key, seq, data)}}
		s, err := evidence.Capture(ctx, db, evidence.Scope{Name: "test", Until: 2}, evidence.Source{Reader: db, Cut: cut})
		if err != nil {
			t.Fatal(err)
		}
		return s
	}
	a, b, c := capture("first", "one"), capture("second", "one"), capture("third", "two")
	r := &sequenceReader{Reader: db}
	open := evidence.OpenSequence(r)
	first, err := open(ctx, a.ID())
	if err != nil {
		t.Fatal(err)
	}
	pin := first.Cuts()[0].Refs[0]
	body, err := first.Resolve(pin)
	if err != nil {
		t.Fatal(err)
	}
	body[0] = 'x'
	second, err := open(ctx, b.ID())
	if err != nil || r.blocks != 1 || r.manifests != 2 {
		t.Fatal(r, err)
	}
	if _, err := second.Resolve(pin); !errors.Is(err, evidence.ErrEvidence) {
		t.Fatal("accepted old pin", err)
	}
	body, err = second.Resolve(second.Cuts()[0].Refs[0])
	if err != nil || string(body) != "one" {
		t.Fatal(body, err)
	}
	r.corrupt = b.ID()
	if _, err := open(ctx, b.ID()); !errors.Is(err, evidence.ErrEvidence) {
		t.Fatal("unchecked manifest", err)
	}
	r.corrupt = c.Cuts()[0].Refs[0].PayloadHash
	if _, err := open(ctx, c.ID()); !errors.Is(err, evidence.ErrEvidence) {
		t.Fatal("unchecked block", err)
	}
	r.corrupt = ""
	if _, err := open(ctx, c.ID()); err != nil {
		t.Fatal(err)
	}
	r.corrupt = pin.PayloadHash
	if _, err := open(ctx, a.ID()); !errors.Is(err, evidence.ErrEvidence) {
		t.Fatal("retained older cut", err)
	}
	if _, err := evidence.OpenSequence(r)(ctx, b.ID()); !errors.Is(err, evidence.ErrEvidence) {
		t.Fatal("leaked across queries", err)
	}
	cancelled, cancel := context.WithCancel(ctx)
	cancel()
	if _, err := open(cancelled, c.ID()); err != context.Canceled {
		t.Fatal(err)
	}
}
