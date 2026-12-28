package maintenance

import (
	"errors"
	"testing"
)

func TestZeroCrossings(t *testing.T) {
	g := NewReachability()
	for _, k := range []string{"left", "right", "shared", "orphan"} {
		if err := g.Add(k, 42); err != nil {
			t.Fatal(err)
		}
	}
	edge := func(key string, delta int, want bool) {
		t.Helper()
		descend, err := g.Edge(key, delta)
		if err != nil || descend != want {
			t.Fatalf("key=%s delta=%d descend=%v err=%v", key, delta, descend, err)
		}
	}
	edge("left", 1, true)
	edge("shared", 1, true)
	edge("right", 1, true)
	edge("shared", 1, false)
	edge("left", -1, true)
	edge("shared", -1, false)
	if len(g.Candidates()) != 2 || g.Candidates()["left"] != 42 {
		t.Fatal(g.Candidates())
	}
	g.Commit()
	if g.Len() != 2 || g.Has("left") || !g.Has("shared") {
		t.Fatal("wrong retained closure")
	}
	if _, err := g.Edge("orphan", 1); !errors.Is(err, ErrInventory) {
		t.Fatal(err)
	}
	edge("right", -1, true)
	edge("shared", -1, true)
	if _, err := g.Edge("shared", -1); !errors.Is(err, ErrInventory) {
		t.Fatal(err)
	}
	edge("shared", 1, true)
	if _, dead := g.Candidates()["shared"]; dead {
		t.Fatal("relinked child still retired")
	}
}
