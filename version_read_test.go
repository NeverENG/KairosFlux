package kairosflux_test

import (
	"fmt"
	"testing"

	kf "github.com/ChronoBrew/KairosFlux"
)

func TestGetVersionPinned(t *testing.T) {
	opts := kf.Options{DataDir: t.TempDir()}
	db, err := kf.NewEmbedded(opts)
	if err != nil {
		t.Fatal(err)
	}
	const key = "demo:v1:current"
	for i, ts := range []int64{100, 100, 90} {
		if _, err = db.PutVersioned(key, []byte{byte(i)}, ts, "test", 7); err != nil {
			t.Fatal(err)
		}
	}
	check := func() {
		v, ok, err := db.GetVersion(key, 2)
		if err != nil || !ok || v.Seq != 2 || v.LogicalKey != key || v.WriteNanos != 100 || v.Source != "test" || v.SchemaVer != 7 || v.PersistedHash != v.PayloadHash() || len(v.Payload) != 1 || v.Payload[0] != 1 {
			t.Fatalf("pinned read: %+v %v", v, err)
		}
		v.Payload[0] = 9
		for _, seq := range []uint64{0, 4} {
			if _, ok, err := db.GetVersion(key, seq); err != nil || ok {
				t.Fatalf("unexpected %d: %v %v", seq, ok, err)
			}
		}
	}
	check()
	check()
	if err = db.Close(); err != nil {
		t.Fatal(err)
	}
	db, err = kf.Open(opts)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	check()
}

func BenchmarkVersionRead(b *testing.B) {
	for _, n := range []int{16, 256} {
		db, err := kf.NewEmbedded(kf.Options{DataDir: b.TempDir()})
		if err != nil {
			b.Fatal(err)
		}
		for i := 1; i <= n; i++ {
			if _, err = db.PutVersioned("event", []byte("sample"), int64(i), "bench", 1); err != nil {
				b.Fatal(err)
			}
		}
		b.Run(fmt.Sprintf("point/%d", n), func(b *testing.B) {
			for b.Loop() {
				if _, ok, err := db.GetVersion("event", uint64(n/2)); !ok || err != nil {
					b.Fatal(err)
				}
			}
		})
		b.Run(fmt.Sprintf("history/%d", n), func(b *testing.B) {
			for b.Loop() {
				if vs, err := db.ListVersions("event"); err != nil || len(vs) != n || vs[n/2-1].Seq != uint64(n/2) {
					b.Fatal(err)
				}
			}
		})
		if err = db.Close(); err != nil {
			b.Fatal(err)
		}
	}
}
