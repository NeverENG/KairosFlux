package storage

import (
	"bufio"
	"encoding/binary"
	"fmt"
	"os"
	"path/filepath"
	"testing"
)

func reopenedIndex(t *testing.T) (*SSTable, string) {
	t.Helper()
	opts := testOptions(t)
	var rows []LogEntry
	for i := 0; i < 512; i++ {
		key := []byte(fmt.Sprintf("id:%04d:current", 2*i))
		rows = append(rows, LogEntry{Key: key, Value: key})
	}
	if err := NewSSTable(opts).WriteToSSTable(rows); err != nil {
		t.Fatal(err)
	}
	ss := NewSSTable(opts)
	ss.LoadSSTableMetaList()
	if len(ss.Metas()) != 1 {
		t.Fatal(ss.Metas())
	}
	path := ss.Metas()[0].Filepath
	t.Cleanup(func() { ss.closeFile(path) })
	if ss.indexCache[path] == nil || ss.cachedBloom(path) != nil {
		t.Fatal("expected recovered index and deferred bloom")
	}
	return ss, path
}

func TestReopenDeferBloomUntilMiss(t *testing.T) {
	ss, path := reopenedIndex(t)
	check := func() {
		t.Helper()
		for _, k := range []string{"id:0000:current", "id:0512:current", "id:1022:current"} {
			if v, ok := ss.ReadFromSSTable(path, []byte(k)); !ok || string(v) != k {
				t.Fatal(k, ok, string(v))
			}
		}
	}
	check()
	if ss.cachedBloom(path) != nil {
		t.Fatal("hit loaded filter")
	}
	if _, ok := ss.ReadFromSSTable(path, []byte("id:0511:current")); ok {
		t.Fatal("false hit")
	}
	if load := ss.cachedBloom(path); load == nil || load() == nil {
		t.Fatal("miss did not populate filter")
	}
	check()
}

func TestReopenConcurrentBloom(t *testing.T) {
	ss, path := reopenedIndex(t)
	reads := make(chan *PartitionedBloom, 32)
	start := make(chan struct{})
	for range cap(reads) {
		go func() { <-start; reads <- ss.getBloom(path) }()
	}
	close(start)
	first := <-reads
	if first == nil || !first.MayContain([]byte("id:0512:current")) {
		t.Fatal("invalid filter")
	}
	for i := 1; i < cap(reads); i++ {
		if <-reads != first {
			t.Fatal("duplicate decoding")
		}
	}
	ss.DeleteSSTable(ss.Metas()[0])
	if ss.cachedBloom(path) != nil {
		t.Fatal("retired filter")
	}
}

// Isolate the tradeoff for absent keys. Each cold sample starts with the
// recovered block index and no decoded filter, on the same OS-cached file.
func BenchmarkReopenMissingProfile(b *testing.B) {
	opts := Options{Dir: b.TempDir()}
	rows := make([]LogEntry, 0, 32768)
	for i := range 16384 {
		for _, suffix := range []string{":current", ":v00000000000000000001"} {
			rows = append(rows, LogEntry{Key: []byte(fmt.Sprintf("profile/%07d%s", i, suffix)), Value: []byte("v")})
		}
	}
	if err := NewSSTable(opts).WriteToSSTable(rows); err != nil {
		b.Fatal(err)
	}
	ss := NewSSTable(opts)
	ss.LoadSSTableMetaList()
	m := ss.Metas()[0]
	defer ss.closeFile(m.Filepath)
	key := []byte("profile/0008000:v00000000000000000002")
	miss := func(b *testing.B) {
		if _, found, err := ss.readPoint(m.Filepath, key, m.Size); err != nil || found {
			b.Fatal(found, err)
		}
	}
	b.Run("cold-filter", func(b *testing.B) {
		for b.Loop() {
			ss.bloomMu.Lock()
			delete(ss.bloomCache, m.Filepath)
			ss.bloomMu.Unlock()
			miss(b)
		}
	})
	b.Run("warm-filter", func(b *testing.B) {
		miss(b)
		for b.Loop() {
			miss(b)
		}
	})
}

func TestReopenLegacyDataOnly(t *testing.T) {
	opts := testOptions(t)
	path := filepath.Join(opts.Dir, "1.sst")
	data := []byte("\x00\x00\x00\x01a\x00\x00\x00\x01b\x00\x00\x00\x01c\x00\x00\x00\x01d")
	if err := os.WriteFile(path, data, 0600); err != nil {
		t.Fatal(err)
	}
	ss := NewSSTable(opts)
	ss.LoadSSTableMetaList()
	if len(ss.Metas()) != 1 || ss.Metas()[0].MaxKeyKnown {
		t.Fatal("unexpected upper bound")
	}
	if v, ok := ss.ReadFromSSTable(path, []byte("c")); !ok || string(v) != "d" {
		t.Fatal(v, ok)
	}
}

func TestReopenRejectInvalidIndexBounds(t *testing.T) {
	ss, path := reopenedIndex(t)
	m := ss.Metas()[0]
	start := ss.indexCache[path].dataEnd
	f, err := os.OpenFile(path, os.O_RDWR, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	var n [4]byte
	if _, err := f.ReadAt(n[:], start); err != nil {
		t.Fatal(err)
	}
	offset := start + 4 + int64(binary.BigEndian.Uint32(n[:]))
	for _, at := range []int64{m.Size - indexFooterSize, start, offset} {
		var orig [4]byte
		if _, err := f.ReadAt(orig[:], at); err != nil {
			t.Fatal(err)
		}
		if _, err := f.WriteAt([]byte{255, 255, 255, 255}, at); err != nil {
			t.Fatal(err)
		}
		if readBlockIndex(f, m.Size) != nil {
			t.Fatalf("accepted malformed field at %d", at)
		}
		if _, err := f.WriteAt(orig[:], at); err != nil {
			t.Fatal(err)
		}
	}
}

// Tail recovery reuses a single buffer across files. Verify earlier tables
// still exclude missing keys and accept every real key after that reuse.
func TestReopenInlineBloomBudget(t *testing.T) {
	opts := testOptions(t)
	src := NewSSTable(opts)
	for i := range 3 {
		rows := make([]LogEntry, 256)
		for j := range rows {
			k := []byte(fmt.Sprintf("id/%d/%03d:current", i, j))
			rows[j] = LogEntry{Key: k, Value: k}
		}
		if err := src.WriteToSSTable(rows); err != nil {
			t.Fatal(err)
		}
	}
	fresh := NewSSTable(opts)
	fresh.LoadSSTableMetaList()
	if len(fresh.Metas()) != 3 {
		t.Fatal("missing table")
	}
	for i, m := range src.Metas() {
		load := fresh.cachedBloom(m.Filepath)
		if load == nil || load() == nil {
			t.Fatal("missing inline filter", i)
		}
		pb := load()
		for j := range 256 {
			k := []byte(fmt.Sprintf("id/%d/%03d:current", i, j))
			if !pb.MayContain(k) {
				t.Fatal("filter changed", string(k))
			}
		}
		if pb.MayContain([]byte("absent:other")) {
			t.Fatal("filter failed to exclude probe")
		}
	}
	m := src.Metas()[0]
	f, err := os.Open(m.Filepath)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	state := indexRecovery{reader: bufio.NewReaderSize(nil, 128<<10), budget: 4096}
	idx, pb := readIndexTail(f, m.Size, &state)
	if idx == nil || pb == nil || state.budget >= 4096 {
		t.Fatal("expected filter and budget charge")
	}
	cost := 4096 - state.budget
	for _, budget := range []int{0, cost - 1, cost} {
		state.budget = budget
		idx, pb = readIndexTail(f, m.Size, &state)
		if idx == nil || (pb != nil) != (budget == cost) || state.budget < 0 || (pb == nil && state.budget != budget) {
			t.Fatal("budget boundary", budget, state.budget)
		}
	}
	state = indexRecovery{reader: bufio.NewReaderSize(nil, 64), budget: 4096}
	idx, pb = readIndexTail(f, m.Size, &state)
	if idx == nil || pb != nil || state.budget != 4096 {
		t.Fatal("partial tail should stay lazy")
	}
}

func TestReopenInlineBloomBadTrailer(t *testing.T) {
	opts := testOptions(t)
	src := NewSSTable(opts)
	var rows []LogEntry
	for j := range 100 {
		rows = append(rows, entry(fmt.Sprintf("id%03d:v1", j), "ok"))
	}
	if err := src.WriteToSSTable(rows); err != nil {
		t.Fatal(err)
	}
	m := src.Metas()[0]
	f, err := os.OpenFile(m.Filepath, os.O_WRONLY, 0)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = f.WriteAt([]byte{0, 0, 0, 0}, m.Size-indexFooterSize-4); err != nil {
		t.Fatal(err)
	}
	if err = f.Close(); err != nil {
		t.Fatal(err)
	}
	fresh := NewSSTable(opts)
	fresh.LoadSSTableMetaList()
	defer fresh.closeFile(m.Filepath)
	if fresh.indexCache[m.Filepath] == nil || fresh.cachedBloom(m.Filepath) != nil {
		t.Fatal("corrupt bloom must not displace block index")
	}
	if _, found, err := fresh.readPoint(m.Filepath, []byte("id003:v2"), m.Size); found || err != nil {
		t.Fatal(found, err)
	}
	if v, found, err := fresh.readPoint(m.Filepath, []byte("id003:v1"), m.Size); !found || err != nil || string(v) != "ok" {
		t.Fatal(found, err, string(v))
	}
}

// Crossing all shard boundaries must never make file completion order decide
// the newest value. Unrelated files are not part of the recovered view.
func TestReopenParallelOrder(t *testing.T) {
	opts := testOptions(t)
	src := NewSSTable(opts)
	const tables = 201
	for i := range tables {
		if err := src.WriteToSSTable([]LogEntry{entry("k", fmt.Sprint(i))}); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.WriteFile(filepath.Join(opts.Dir, "incomplete.sst.pending"), []byte("x"), 0600); err != nil {
		t.Fatal(err)
	}
	fresh := NewSSTable(opts)
	fresh.LoadSSTableMetaList()
	if len(fresh.Metas()) != tables {
		t.Fatal(len(fresh.Metas()))
	}
	for i, m := range fresh.Metas() {
		if m.Filepath != src.Metas()[i].Filepath || fresh.indexCache[m.Filepath] == nil {
			t.Fatal("wrong table", i)
		}
	}
	defer fresh.closeFile(fresh.Metas()[tables-1].Filepath)
	v, err := fresh.lookupNewest(fresh.Metas(), []byte("k"))
	if err != nil || string(v) != fmt.Sprint(tables-1) {
		t.Fatal(v, err)
	}
}
