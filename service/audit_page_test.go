package service

import (
	"fmt"
	"reflect"
	"sort"
	"testing"

	"github.com/ChronoBrew/KairosFlux/internal/temporal"
	"github.com/ChronoBrew/KairosFlux/kairnet/codec"
	"github.com/ChronoBrew/KairosFlux/kairnet/negotiate"
	"github.com/ChronoBrew/KairosFlux/proto"
)

func TestAuditPageLogicalOrder(t *testing.T) {
	kv := setupTemporalTest(t)
	ts := NewTemporalStore(kv)
	keys := []string{"p", "p/child", "p/child-1", "p/child/item", "p0", "p1", "p:v00000000000000000001:next", "p:current", "p:a", "pa", "pa:b", "pa:c", "pa0", "p\xff", "p\xff\x00", "p\xff\xfftail", "q", "\xff\xff", "\xff\xffz"}
	sort.Strings(keys)
	for i, key := range keys {
		for j := 1; j <= 2; j++ {
			if _, err := ts.PutVersioned(key, []byte(fmt.Sprint(key, j)), int64(j), fmt.Sprint("agent", j), 1); err != nil {
				t.Fatal(err)
			}
		}
		if i == 8 {
			kv.storage.Flush()
		}
	}
	for _, prefix := range []string{"p/", "p", "pa", "p:v", "p\xff", "\xff\xff", ""} {
		t.Run(fmt.Sprintf("%x", prefix), func(t *testing.T) {
			var want []string
			for _, key := range keys {
				if len(key) >= len(prefix) && key[:len(prefix)] == prefix {
					want = append(want, key+"@1", key+"@2")
				}
			}
			for _, limit := range []uint32{1, 2, 5, 9, 0} {
				var after *ListWritesCursor
				var got []string
				for {
					page, more, err := ts.ListWritesPage(prefix, 0, 0, "", after, limit)
					if err != nil {
						t.Fatal(err)
					}
					got = append(got, pageKeys(t, page)...)
					if !more {
						break
					}
					if len(got) >= len(want) || len(page.Entries) == 0 || len(page.Entries) != int(limit) {
						t.Fatalf("limit %d invalid page at %d", limit, len(got))
					}
					last := page.Entries[len(page.Entries)-1]
					after = &ListWritesCursor{LogicalKey: last.LogicalKey, Seq: last.Seq}
				}
				if !reflect.DeepEqual(got, want) {
					t.Fatalf("limit %d got %q want %q", limit, got, want)
				}
			}
			all, err := ts.ListWrites(prefix, 0, 0, "")
			if err != nil || !reflect.DeepEqual(pageKeys(t, all), want) {
				t.Fatal("full audit", err)
			}
			fp, err := ts.ReplayFingerprint(prefix, 0)
			if err != nil || int(fp.KeyCount) != len(want)/2 || len(fp.Mismatches) != 0 {
				t.Fatalf("replay: %+v %v", fp, err)
			}
		})
	}
}

func TestAuditCursorAcrossManyRevisions(t *testing.T) {
	kv := setupTemporalTest(t)
	for i := 1; i <= 512; i++ {
		key := fmt.Sprintf("user/%06d", i)
		if err := kv.storage.Put([]byte(temporal.VersionStorageKey(key, 1)), temporal.EncodeVersionValue(1, []byte(key))); err != nil {
			t.Fatal(err)
		}
	}
	kv.storage.Flush()
	ts := NewTemporalStore(kv)
	var cursor *ListWritesCursor
	count := 0
	for {
		p, more, err := ts.ListWritesPage("user/", 0, 0, "", cursor, 31)
		if err != nil {
			t.Fatal(err)
		}
		for _, e := range p.Entries {
			count++
			if e.LogicalKey != fmt.Sprintf("user/%06d", count) || string(e.Payload) != e.LogicalKey || !e.HashOK {
				t.Fatal(e)
			}
			cursor = &ListWritesCursor{LogicalKey: e.LogicalKey, Seq: e.Seq}
		}
		if !more {
			break
		}
	}
	if count != 512 {
		t.Fatal(count)
	}
}

func TestAuditPageNestedV2(t *testing.T) {
	addr, kv := startRouterWithStore(t, DefaultV2WindowSafetyValveN)
	ts := NewTemporalStore(kv)
	keys := []string{"p", "p/child", "p/child/item", "p:current", "p\xfftail"}
	for _, key := range keys {
		for _, source := range []string{"agent-a", "agent-b"} {
			if _, err := ts.PutVersioned(key, []byte(key), 1, source, 1); err != nil {
				t.Fatal(err)
			}
		}
	}
	kv.storage.Flush()
	c := dialV2(t, addr, negotiate.AckEvery)
	defer c.close()
	var cursor []byte
	for i, want := range keys {
		msg := c.listWritesPage(uint32(i+1), "p", 0, 0, "agent-b", cursor, 1)
		page, counts, next, ok := proto.DecodeListWritesResponseV2(msg.Payload)
		if msg.Header.Opcode != codec.OpcodeOK || !ok || len(page) != 1 || len(counts) != 1 || page[0].LogicalKey != want || page[0].Seq != 2 || page[0].Source != "agent-b" || !page[0].HashOK || string(page[0].Payload) != want {
			t.Fatalf("page %d = %+v, counts %+v", i, page, counts)
		}
		if (len(next) > 0) != (i+1 < len(keys)) {
			t.Fatalf("unexpected cursor %q", next)
		}
		cursor = next
	}
}

type seekingAuditStore struct {
	*KVServer
	visits, skips int
	whenSkipping  func()
}

func (s *seekingAuditStore) ScanRawSeek(start, end []byte, visit func([]byte, []byte) ([]byte, bool)) error {
	return s.KVServer.ScanRawSeek(start, end, func(k, v []byte) ([]byte, bool) {
		s.visits++
		next, more := visit(k, v)
		if len(next) > 0 {
			s.skips++
			if s.whenSkipping != nil {
				s.whenSkipping()
				s.whenSkipping = nil
			}
		}
		return next, more
	})
}

func TestAuditPageSeekParentDuringWithdrawal(t *testing.T) {
	kv := setupTemporalTest(t)
	put := func(logical string) {
		if err := kv.storage.Put([]byte(temporal.VersionStorageKey(logical, 1)), temporal.EncodeVersionValue(1, []byte(logical))); err != nil {
			t.Fatal(err)
		}
	}
	const parent = "profile/0"
	put(parent)
	for i := 0; i < 8192; i++ {
		put(fmt.Sprintf("profile/%05d", i))
	}
	kv.storage.Flush()
	store := &seekingAuditStore{KVServer: kv, whenSkipping: func() {
		if err := kv.storage.Delete([]byte(temporal.VersionStorageKey(parent, 1))); err != nil {
			t.Fatal(err)
		}
		kv.storage.Flush()
	}}
	ts := NewTemporalStore(store)
	for _, first := range []string{parent, "profile/00000"} {
		store.visits, store.skips = 0, 0
		page, more, err := ts.ListWritesPage("profile/", 0, 0, "", nil, 8)
		if err != nil || !more || len(page.Entries) != 8 || page.Entries[0].LogicalKey != first || store.skips == 0 || store.visits > 16 {
			t.Fatalf("first=%q visits=%d skips=%d rows=%v err=%v", first, store.visits, store.skips, pageKeys(t, page), err)
		}
		t.Logf("first=%q visits=%d skips=%d", first, store.visits, store.skips)
	}
}
