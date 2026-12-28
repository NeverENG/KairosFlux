package semantic

import (
	"math/rand/v2"
	"testing"
)

func TestIncrementalOverlap(t *testing.T) {
	r := rand.New(rand.NewPCG(5, 7))
	x := newTokenIndex()
	a := Endpoint{Family{"measurements", "m/*"}, "ref"}
	b := Endpoint{Family{"devices", "d:*"}, "id"}
	var counts [2][17]int
	for wave := range 2048 {
		for side, e := range []Endpoint{a, b} {
			i, n := r.IntN(17), r.IntN(4)
			counts[side][i] = n
			x.replace("measurements", e, string(rune('a'+i)), n)
		}
		var want overlap
		for i, n := range counts[0] {
			if counts[1][i] == 1 && n > 0 {
				want.Hits += n
				want.Distinct++
			}
			if counts[1][i] > 1 {
				want.Collisions += n
			}
		}
		if got := x.scores[Relation{a, b}]; got != want {
			t.Fatal(wave, got, want)
		}
	}
}
