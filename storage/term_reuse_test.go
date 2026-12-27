package storage

import (
	"bytes"
	"fmt"
	"os"
	"testing"
)

func stripeFixture(prefix string, n int) []LogEntry {
	rows := make([]LogEntry, n)
	for i := range rows {
		rows[i] = LogEntry{[]byte(fmt.Sprintf("%s%05d", prefix, i)), []byte("common")}
	}
	rows[0].Value = nil
	rows[1].Value = []byte{}
	rows[13].Value = []byte("target")
	return rows
}

func TestMergeTermSeals(t *testing.T) {
	for _, fault := range []string{"none", "row", "column", "digest", "truncated", "legacy", "revision", "missing", "shadow", "oversize", "bad-count", "last-block"} {
		t.Run(fault, func(t *testing.T) {
			n := stripeRows
			if fault == "last-block" {
				n += stripeRows - 1
			}
			opts := Options{Dir: t.TempDir(), Projection: wordIndex(), MaxCompactionSize: 2}
			ss := NewSSTable(opts)
			first, second := stripeFixture("a", stripeRows), stripeFixture("b", n)
			if fault == "oversize" {
				second[42].Value = bytes.Repeat([]byte{' '}, maxPendingTerms)
			}
			for _, rows := range [][]LogEntry{first, second} {
				if err := ss.WriteToSSTable(rows); err != nil {
					t.Fatal(err)
				}
			}
			meta := ss.Metas()[1]
			path := meta.Filepath + termSuffix
			data, err := os.ReadFile(path)
			if err != nil {
				t.Fatal(err)
			}
			want := int64(stripeRows)
			expected := []string{"a00013", "b00013"}
			switch fault {
			case "none", "last-block":
				want *= 2
			case "row":
				// Same byte count, valid old sidecar and CRCs. Only the row digest
				// distinguishes the revised main data from the sealed version.
				raw, err := os.ReadFile(meta.Filepath)
				if err != nil {
					t.Fatal(err)
				}
				raw = bytes.Replace(raw, []byte("common"), []byte("target"), 1)
				if err := os.WriteFile(meta.Filepath, raw, 0600); err != nil {
					t.Fatal(err)
				}
				expected = []string{"a00013", "b00002", "b00013"}
			case "column":
				data[0] ^= 1
			case "digest":
				data[len(data)-sealFooter-1] ^= 1
			case "truncated":
				data = data[:len(data)-1]
			case "legacy":
				data = data[:stripeBytesFor(stripeBlocks)]
			case "bad-count":
				clear(data[len(data)-sealFooter : len(data)-4])
			case "revision":
				opts.Projection.Revision = "words/2"
				want = 0
			case "missing":
				if err := os.Remove(path); err != nil {
					t.Fatal(err)
				}
			case "shadow":
				if err := ss.WriteToSSTable([]LogEntry{{second[13].Key, nil}}); err != nil {
					t.Fatal(err)
				}
				expected = expected[:1]
			}
			if fault != "missing" {
				if err := os.WriteFile(path, data, 0600); err != nil {
					t.Fatal(err)
				}
			}
			db := NewEngine(opts)
			before := ReadCompactionStats()
			db.CompactSSTable(0)
			got := ReadCompactionStats().TermReusedRows - before.TermReusedRows
			if err := db.Close(); err != nil {
				t.Fatal(err)
			}
			if got != want {
				t.Fatalf("reused %d rows, want %d", got, want)
			}
			db = NewEngine(opts)
			defer db.Close()
			rows, stats, err := db.LookupTerms(t.Context(), opts.Projection.Revision, "target")
			if err != nil || len(rows) != len(expected) || stats.FallbackBlocks != 0 || len(db.sst.Metas()) != 1 {
				t.Fatal(len(rows), stats, err)
			}
			for i, k := range expected {
				if string(rows[i].Key) != k {
					t.Fatal(i, string(rows[i].Key), k)
				}
			}
		})
	}
}

func TestTermSealSeparatesEmptyAndTombstone(t *testing.T) {
	var a, b stripeSeals
	a.row([]byte("k"), nil)
	b.row([]byte("k"), []byte{})
	if a.sum("rev", nil) == b.sum("rev", nil) {
		t.Fatal("lost tombstone marker")
	}
}

// A new output must remain reusable by the next level. An old or damaged
// stripe is rebuilt once, while adjacent sealed stripes retain their masks.
func TestMergeResealsRebuiltStripes(t *testing.T) {
	opts := Options{Dir: t.TempDir(), Projection: wordIndex()}
	ss := NewSSTable(opts)
	defer ss.closeFiles()
	for _, prefix := range []string{"a", "b"} {
		if err := ss.WriteToSSTable(stripeFixture(prefix, stripeRows)); err != nil {
			t.Fatal(err)
		}
	}
	inputs := ss.Metas()
	if err := os.Remove(inputs[0].Filepath + termSuffix); err != nil {
		t.Fatal(err)
	}
	for level := 1; level <= 2; level++ {
		before := ReadCompactionStats()
		merged := ss.buildMerged(inputs, level)
		if merged == nil {
			t.Fatal(level)
		}
		after := ReadCompactionStats()
		if after.TermReusedRows-before.TermReusedRows != int64(stripeRows*level) || after.TermReadBytes-before.TermReadBytes != int64(level)*(stripeBytesFor(stripeBlocks)+sealFooter+32) {
			t.Fatal(level, before, after)
		}
		inputs = []*SSTableMeta{merged}
	}
}
