package kairosflux_test

import (
	"context"
	"errors"
	"testing"
	"time"

	kf "github.com/ChronoBrew/KairosFlux"
	"github.com/ChronoBrew/KairosFlux/evolution"
	"github.com/ChronoBrew/KairosFlux/internal/researchdata"
)

func TestNetworkVersionSignalsAndRecovery(t *testing.T) {
	dir := t.TempDir()
	db, err := kf.Serve(kf.Options{DataDir: dir, Port: freePort(t)})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if db != nil {
			db.Close()
		}
	})
	client := researchdata.NewV2Store(db.Addr(), 5*time.Second)
	ctx, cancel := context.WithTimeout(t.Context(), 12*time.Second)
	defer cancel()
	const key = "research:observation:1"
	stop := errors.New("seen")
	err = evolution.Observe(ctx, []evolution.Key{{Store: db, Name: key}}, func(context.Context, int) error {
		v, found, err := db.CurrentVersion(key)
		if err != nil {
			return err
		}
		if !found {
			seq, err := client.PutVersioned(key, []byte("first"), "instrument")
			if err != nil || seq != 1 {
				t.Fatal(seq, err)
			}
			return nil
		}
		if v.Seq == 1 && string(v.Payload) == "first" {
			seq, ok, err := db.PutVersionedIf(key, 1, []byte("second"), 2, "local", 1)
			if err != nil || !ok || seq != 2 {
				t.Fatal(seq, ok, err)
			}
			return nil
		}
		if v.Seq != 2 || string(v.Payload) != "second" {
			t.Fatal(v)
		}
		return stop
	})
	if !errors.Is(err, stop) {
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	db = nil
	reopened, err := kf.Open(kf.Options{DataDir: dir})
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	for i, want := range []string{"first", "second"} {
		v, ok, err := reopened.GetVersion(key, uint64(i+1))
		if err != nil || !ok || string(v.Payload) != want || v.PersistedHash != v.PayloadHash() {
			t.Fatal(v, ok, err)
		}
	}
}
