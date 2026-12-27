package storage

import (
	"os"
	"path/filepath"
	"testing"
)

// The sparse column is last in physical order. The first stripe establishes
// its rank, the second is excluded by one read, the short tail still hits.
func TestTermDensityOrdering(t *testing.T) {
	opts := testOptions(t)
	opts.Projection = wordIndex()
	path := filepath.Join(opts.Dir, "density.sst")
	w := NewSSTable(opts).newTerms(path)
	if w == nil {
		t.Fatal("missing term writer")
	}
	defer w.abort()
	const dense, sparse = 1, 80
	const stripeBytes = stripeBlocks*8 + 4
	for stripe := range 3 {
		w.rows = stripeBlocks * SSTableBlockSize
		if stripe == 2 {
			w.rows = 2
		}
		for i := range stripeBlocks {
			w.lanes[dense][i] = ^uint64(0)
		}
		if stripe != 1 {
			w.lanes[sparse][0] = 2
		}
		w.flush()
	}
	w.publish()
	f, err := os.OpenFile(path+termSuffix, os.O_RDWR, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	seed := termSeed(path, opts.Projection.Revision)
	p := probe{want: signature{1 << dense, 1 << (sparse - 64)}}
	var out [stripeBlocks]uint64
	if !p.masks(f, seed, 0, out[:]) || out[0] != 2 || p.columns[0] != sparse {
		t.Fatal("density", out[0], p.columns)
	}
	if !p.masks(f, seed, stripeBlocks, out[:]) || out != [stripeBlocks]uint64{} || p.stats.IndexBytes != 3*stripeBytes {
		t.Fatal("early stop", p.stats)
	}
	if !p.masks(f, seed, 2*stripeBlocks, out[:1]) || out[0] != 2 || p.stats.IndexBytes != 3*stripeBytes+24 {
		t.Fatal("partial stripe", p.stats)
	}
	// A corrupt zero cannot be used as an exclusion proof.
	if _, err := f.WriteAt([]byte{1}, (128+sparse)*stripeBytes); err != nil {
		t.Fatal(err)
	}
	if p.masks(f, seed, stripeBlocks, out[:]) || p.stats.FallbackBlocks != stripeBlocks {
		t.Fatal("bad CRC", p.stats)
	}
	// Damage in the sample must not remove a term from later probes.
	if _, err := f.WriteAt([]byte{0}, dense*stripeBytes); err != nil {
		t.Fatal(err)
	}
	if p.masks(f, seed, 0, out[:]) || len(p.columns) != 2 {
		t.Fatal("truncated column plan")
	}
	if !p.masks(f, seed, 2*stripeBlocks, out[:1]) || out[0] != 2 {
		t.Fatal("lost tail after damaged sample")
	}
}
