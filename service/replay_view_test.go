package service

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/ChronoBrew/KairosFlux/client"
	"github.com/ChronoBrew/KairosFlux/config"
	"github.com/ChronoBrew/KairosFlux/internal/temporal"
	"github.com/ChronoBrew/KairosFlux/kairnet/codec"
	"github.com/ChronoBrew/KairosFlux/kairnet/negotiate"
	"github.com/ChronoBrew/KairosFlux/predicate"
	"github.com/ChronoBrew/KairosFlux/proto"
)

func TestReplayUnavailableSource(t *testing.T) {
	addr, kv := startRouterWithStore(t, DefaultV2WindowSafetyValveN)
	ts := NewTemporalStore(kv)
	const key = "profile/37"
	for i, value := range []string{"old", "corrected"} {
		if _, err := ts.PutVersioned(key, []byte(value), int64(i+1), "fixture", 1); err != nil {
			t.Fatal(err)
		}
		kv.storage.Flush()
	}
	files, err := filepath.Glob(filepath.Join(config.G.SSTablePath, "*.sst"))
	if err != nil || len(files) != 2 {
		t.Fatal(files, err)
	}
	// Remove the older source, leaving a valid current pointer and newest payload.
	if err := os.Rename(files[0], files[0]+".offline"); err != nil {
		t.Fatal(err)
	}
	check := func(name string, err error, empty bool) {
		t.Helper()
		if !errors.Is(err, os.ErrNotExist) || !empty {
			t.Errorf("%s: partial or missing error: %v", name, err)
		}
	}
	versions, err := ts.ListVersions(key)
	check("versions", err, len(versions) == 0)
	_, found, err := ts.GetAsOf(key, 1)
	check("as of", err, !found)
	fp, err := ts.ReplayFingerprint("profile/", 0)
	check("fingerprint", err, fp.Fingerprint == "")
	writes, err := ts.ListWrites("profile/", 0, 0, "")
	check("writes", err, len(writes.Entries) == 0)
	page, more, err := ts.ListWritesPage("profile/", 0, 0, "", nil, 1)
	check("page", err, !more && len(page.Entries) == 0)
	c, err := client.New(client.Options{Addrs: []string{addr}})
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Second)
	defer cancel()
	if _, err := c.Scan(ctx, []byte("profile/"), []byte("profile0"), predicate.Predicate{}); err == nil {
		t.Error("v1 scan succeeded")
	}
	v := dialV2(t, addr, negotiate.AckEvery)
	defer v.close()
	v.send(codec.OpcodeScan, codec.TypeUnspecified, 1, proto.EncodeScanRequest(proto.ScanRequest{Start: []byte("profile/"), End: []byte("profile0")}))
	for i, msg := range []*codec.MessageV2{
		v.recv(), v.listVersions(2, key), v.getAsOf(3, key, 1),
		v.replayFingerprint(4, "profile/"), v.listWrites(5, "profile/", 0, 0, ""),
		v.listWritesPage(6, "profile/", 0, 0, "", nil, 1),
	} {
		if _, reason, ok := proto.DecodeV2ErrPayload(msg.Payload); !ok || reason != "error" {
			t.Errorf("request %d reason %q", i+1, reason)
		}
		if msg.Header.Opcode != codec.OpcodeErr || msg.Header.CorrID != uint32(i+1) {
			t.Errorf("request %d: %+v", i+1, msg.Header)
		}
	}
	if err := os.Rename(files[0]+".offline", files[0]); err != nil {
		t.Fatal(err)
	}
	if msg := v.replayFingerprint(7, "profile/"); msg.Header.Opcode != codec.OpcodeOK {
		t.Fatal(msg.Header)
	}
	if vv, ok, err := ts.GetAsOf(key, 1); err != nil || !ok || string(vv.Payload) != "old" {
		t.Fatal(vv, ok, err)
	}
}

type replaySpy struct {
	TemporalRawStore
	scans, gets int
}

func (s *replaySpy) ScanRaw(start, end []byte) []proto.ScanEntry {
	s.scans++
	return s.TemporalRawStore.ScanRaw(start, end)
}
func (s *replaySpy) Get(key []byte) ([]byte, error) {
	s.gets++
	return s.TemporalRawStore.Get(key)
}

func TestReplayOneView(t *testing.T) {
	kv := setupTemporalTest(t)
	ts := NewTemporalStore(kv)
	keys := []string{"p", "p:d", "p:v00000000000000000001:nested", "p:current"}
	for _, key := range keys {
		for i, stamp := range []int64{3, 1, 4} {
			if _, err := ts.PutVersioned(key, []byte{byte(i)}, stamp, "fixture", 1); err != nil {
				t.Fatal(err)
			}
		}
	}
	kv.storage.Flush()
	spy := &replaySpy{TemporalRawStore: kv}
	for _, bound := range []int64{0, 2} {
		spy.scans, spy.gets = 0, 0
		got, err := NewTemporalStore(spy).ReplayFingerprint("p", bound)
		seq := uint64(3)
		if bound > 0 {
			seq = 2
		}
		var want []temporal.Entry
		for _, key := range keys {
			want = append(want, temporal.Entry{LogicalKey: key, Seq: seq, Payload: []byte{byte(seq - 1)}})
		}
		if err != nil || got.KeyCount != 4 || len(got.Mismatches) != 0 || got.Fingerprint != temporal.Fingerprint(want) {
			t.Fatal(got, err)
		}
		if spy.scans != 1 || spy.gets != 0 {
			t.Errorf("scans %d gets %d", spy.scans, spy.gets)
		}
	}
}

// Publish a correction after the first physical row has been delivered.
type correctingStore struct {
	*KVServer
	onFirst func()
}

func (s *correctingStore) ScanRawEach(start, end []byte, visit func([]byte, []byte) bool) error {
	return s.KVServer.ScanRawEach(start, end, func(k, v []byte) bool {
		if s.onFirst != nil {
			s.onFirst()
			s.onFirst = nil
		}
		return visit(k, v)
	})
}

func TestReplayPinnedDuringCorrection(t *testing.T) {
	kv := setupTemporalTest(t)
	writer := NewTemporalStore(kv)
	const key = "profile/42"
	write := func(value string, stamp int64) {
		if _, err := writer.PutVersioned(key, []byte(value), stamp, "fixture", 1); err != nil {
			t.Fatal(err)
		}
		kv.storage.Flush()
	}
	write("old", 1)
	store := &correctingStore{KVServer: kv, onFirst: func() { write("corrected", 2) }}
	reader := NewTemporalStore(store)
	for i, expected := range []string{"old", "corrected"} {
		result, err := reader.ReplayFingerprint("profile/", 0)
		want := temporal.Fingerprint([]temporal.Entry{{LogicalKey: key, Seq: uint64(i + 1), Payload: []byte(expected)}})
		if err != nil || result.KeyCount != 1 || len(result.Mismatches) != 0 || result.Fingerprint != want {
			t.Fatal(result, err)
		}
	}
}
