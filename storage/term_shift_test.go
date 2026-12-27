package storage

import (
	"bytes"
	"fmt"
	"math/rand"
	"os"
	"testing"
)

// Compare both boundary fragments with a bit-at-a-time oracle at every
// offset, including exact words. Unused bits after the tail must stay clear.
func TestAppendMasksEveryOffset(t *testing.T) {
	var src [stripeRows / 8]byte
	rand.New(rand.NewSource(275)).Read(src[:])
	type lane = [stripeBlocks]uint64
	for offset := range stripeRows {
		var got, want [2]lane
		for i := 0; i < offset; i++ {
			got[0][i/64] |= 1 << (i % 64)
		}
		want = got
		for i := range stripeRows {
			if src[i/8]&(1<<(i%8)) != 0 {
				pos := offset + i
				want[pos/stripeRows][pos%stripeRows/64] |= 1 << (pos % 64)
			}
		}
		split := stripeRows - offset
		appendMasks(&got[0], offset, src[:], 0, split)
		appendMasks(&got[1], 0, src[:], split, stripeRows)
		if got != want {
			t.Fatalf("offset %d", offset)
		}
	}
}

// The first misplaced row may come from another table. The input stripe
// must be verified on its own, even when the output already has a prefix.
// Compare all columns, including padding, against a fresh projection.
func TestMergeShiftedStripes(t *testing.T) {
	for _, offset := range []int{1, 63, 64, 65, 2001, 4095} {
		for _, fault := range []string{"none", "corrupt", "withdraw"} {
			t.Run(fmt.Sprintf("%d/%s", offset, fault), func(t *testing.T) {
				opts := Options{Dir: t.TempDir(), Projection: wordIndex()}
				ss := NewSSTable(opts)
				defer ss.closeFiles()
				prefix := make([]LogEntry, offset)
				for i := range prefix {
					prefix[i] = LogEntry{[]byte(fmt.Sprintf("a%05d", i)), []byte("prefix")}
				}
				body := stripeFixture("b", 2*stripeRows)
				for i := range body {
					if i%31 == 0 {
						body[i].Value = nil
					} else if i%29 == 0 {
						body[i].Value = []byte{}
					} else {
						body[i].Value = []byte(fmt.Sprintf("own-%d", i))
					}
				}
				write := func(rows []LogEntry) {
					t.Helper()
					if err := ss.WriteToSSTable(rows); err != nil {
						t.Fatal(err)
					}
				}
				write(prefix)
				write(body)
				reused := int64(2 * stripeRows)
				switch fault {
				case "corrupt":
					name := ss.Metas()[1].Filepath + termSuffix
					data, err := os.ReadFile(name)
					if err != nil {
						t.Fatal(err)
					}
					data[9] ^= 1
					if err := os.WriteFile(name, data, 0600); err != nil {
						t.Fatal(err)
					}
					reused -= stripeRows
				case "withdraw":
					body[13].Value = nil
					write(body[13:14])
					reused -= stripeRows
				}
				before := ReadCompactionStats()
				out := ss.buildMerged(ss.Metas(), 1)
				if out == nil || ReadCompactionStats().TermReusedRows-before.TermReusedRows != reused {
					t.Fatal("first merge", before, ReadCompactionStats())
				}
				before = ReadCompactionStats()
				again := ss.buildMerged([]*SSTableMeta{out}, 2)
				if again == nil || ReadCompactionStats().TermReusedRows-before.TermReusedRows != 2*stripeRows {
					t.Fatal("second merge", before, ReadCompactionStats())
				}
				for _, meta := range []*SSTableMeta{out, again} {
					checkFreshTerms(t, ss, meta, prefix, body)
				}
			})
		}
	}
}

// Use the same basename and revision so the comparison includes output CRCs
// and the new seal directory. The temporary reference is never published.
func checkFreshTerms(t *testing.T, ss *SSTable, meta *SSTableMeta, prefix, body []LogEntry) {
	t.Helper()
	got, err := os.ReadFile(meta.Filepath + termSuffix)
	if err != nil {
		t.Fatal(err)
	}
	w := ss.newTerms(meta.Filepath)
	if w == nil {
		t.Fatal("missing reference writer")
	}
	defer w.abort()
	for _, rows := range [][]LogEntry{prefix, body} {
		for _, r := range rows {
			w.observe(r.Key, r.Value, nil)
		}
	}
	w.flush()
	w.finishSeals()
	if w.f == nil {
		t.Fatal("reference failed")
	}
	want, err := os.ReadFile(w.f.Name())
	if err != nil || !bytes.Equal(got, want) {
		t.Fatal("shifted index differs from full projection", meta.Level, err)
	}
}
