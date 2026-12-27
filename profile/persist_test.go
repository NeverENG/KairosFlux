package profile

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"strings"
	"testing"
)

func TestCheckpointRoundTrips(t *testing.T) {
	ctx := context.Background()
	src, archive := testArchive{}, testArchive{}
	groups := []Group{{Subject: "a"}, {Subject: "b"}, {Subject: "c"}}
	for i := range 90 {
		src.set(fmt.Sprint(i), groups[i%3], int64(85-i), []string{"A", "B", "X", ""}[i%4])
	}
	s := src.capture(t, false)
	x, err := Build(s, flow, 1)
	if err != nil {
		t.Fatal(err)
	}
	var id string
	for range 4 {
		id, err = x.Save(ctx, archive)
		if err != nil {
			t.Fatal(err)
		}
		y, _, err := Restore(ctx, archive, id, s, flow)
		if err != nil {
			t.Fatal(err)
		}
		for _, g := range groups {
			if !reflect.DeepEqual(x.Result(g), y.Result(g)) {
				t.Fatal(g)
			}
			for _, b := range y.groups[g].blocks {
				if b.until-b.from > fanIn {
					t.Fatal("unbounded span")
				}
				direct, err := b.plan.Summarize(b.from, b.until)
				if err != nil || !reflect.DeepEqual(b.exits, direct.exits) {
					t.Fatalf("entry mismatch %+v %+v", b.exits, direct.exits)
				}
			}
		}
		x = y
	}
	stop, cancel := context.WithCancel(ctx)
	cancel()
	if _, err := x.Save(stop, archive); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	for key := range archive {
		if strings.HasPrefix(key, "kf:fold:") {
			delete(archive, key)
		}
	}
	if _, _, err := Restore(ctx, archive, id, s, flow); err == nil {
		t.Fatal("missing leaves accepted")
	}
}
