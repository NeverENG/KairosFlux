package maintenance

import (
	"errors"
	"testing"
)

func TestImageRotation(t *testing.T) {
	ctx := t.Context()
	pages := map[string][]byte{}
	p := &Port{Save: func(k string, b []byte) error { pages[k] = b; return nil }, Load: func(k string) ([]byte, error) { return pages[k], nil }}
	g := NewReachability()
	var image Image
	for i := range 70 {
		key := string(rune(100 + i))
		if err := g.Add(key, i); err != nil {
			t.Fatal(err)
		}
		if _, err := g.Edge(key, 1); err != nil {
			t.Fatal(err)
		}
		if i > 1 {
			if _, err := g.Edge(string(rune(98+i)), -1); err != nil {
				t.Fatal(err)
			}
		}
		b, err := g.Prepare(ctx, image)
		if err != nil {
			t.Fatal(err)
		}
		if err := b.Write(ctx, p); err != nil {
			t.Fatal(err)
		}
		if i > 0 {
			prior, err := Restore(ctx, p, image)
			if err != nil || prior.Has(key) {
				t.Fatal("overwritten prior image", i, err)
			}
		}
		image = b.Image
		g, err = Restore(ctx, p, image)
		if err != nil || !g.Has(key) || g.Len() != min(2, i+1) {
			t.Fatal("bad recovered state", i, err)
		}
	}
	pages[image.slot(0)][0] ^= 1
	if _, err := Restore(ctx, p, image); !errors.Is(err, ErrInventory) {
		t.Fatal("corruption", err)
	}
}
