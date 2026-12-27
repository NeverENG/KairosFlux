package profile_test

import (
	"encoding/json"
	"errors"
	"testing"

	kf "github.com/ChronoBrew/KairosFlux"
	"github.com/ChronoBrew/KairosFlux/profile"
)

func TestReplayAcrossRevisionAndRestart(t *testing.T) {
	opts := kf.Options{DataDir: t.TempDir()}
	db, err := kf.NewEmbedded(opts)
	if err != nil {
		t.Fatal(err)
	}
	group := profile.Group{Subject: "account:A", Object: "content:42"}
	put := func(key string, event profile.Event, write int64) profile.Ref {
		payload, err := json.Marshal(event)
		if err != nil {
			t.Fatal(err)
		}
		seq, err := db.PutVersioned(key, payload, write, "fixture", 1)
		if err != nil {
			t.Fatal(err)
		}
		return profile.Pin(key, seq, payload)
	}
	// Arrival order is the opposite of business order. The replacement is backdated.
	view := profile.Event{Group: group, At: 2, Kind: "V"}
	v1 := put("event:v", view, 200)
	save := put("event:s", profile.Event{Group: group, At: 1, Kind: "S"}, 210)
	view.Group.Object = "content:99"
	v2 := put("event:v", view, 180)
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	db, err = kf.Open(opts)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	latest, ok, err := db.GetAsOf(v1.Key, 200)
	if err != nil || !ok || latest.Seq != v2.Seq {
		t.Fatalf("backfill: %+v %v", latest, err)
	}

	def := profile.Definition{Revision: "saved-return/v1", Steps: []string{"S", "V"}, Decode: func(b []byte) (profile.Event, error) {
		var event profile.Event
		err := json.Unmarshal(b, &event)
		return event, err
	}}
	input := profile.Input{Group: group, From: 0, Until: 3, Complete: true, Refs: []profile.Ref{v1, save}}
	old, err := profile.Load(db, def, input)
	if err != nil {
		t.Fatal(err)
	}
	a, err := old.Summarize(0, 1)
	if err != nil {
		t.Fatal(err)
	}
	b, err := old.Summarize(1, 2)
	if err != nil {
		t.Fatal(err)
	}
	joined, err := a.Then(b)
	if err != nil {
		t.Fatal(err)
	}
	input.Refs[0] = v2
	if _, err = profile.Load(db, def, input); !errors.Is(err, profile.ErrInvalidInput) {
		t.Fatal("revision silently crossed groups", err)
	}
	input.Refs = input.Refs[1:]
	corrected, err := profile.Load(db, def, input)
	if err != nil {
		t.Fatal(err)
	}
	s, err := corrected.Summarize(0, 1)
	if err != nil {
		t.Fatal(err)
	}
	if result, err := s.Result(); err != nil || result.Value != profile.False {
		t.Fatal(result, err)
	}
	if result, err := joined.Result(); err != nil || result.Value != profile.True || result.Certain[1].Ref != v1 {
		t.Fatal(result, err)
	}
}
