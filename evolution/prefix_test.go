package evolution

import "testing"

func TestPrefixWake(t *testing.T) {
	var h Hub
	q := make(chan *Signal, 4)
	a, b, root, exact := &Signal{ready: q}, &Signal{ready: q}, &Signal{ready: q}, &Signal{ready: q}
	off := h.WatchPrefix("a/", a)
	defer h.WatchPrefix("b/", b)()
	defer h.WatchPrefix("a", root)()
	defer h.WatchVersion("a/", exact)()
	h.Published("a/x")
	h.Published("a/y")
	if len(q) != 2 || !a.queued.Load() || !root.queued.Load() {
		t.Fatal("prefix mismatch")
	}
	off()
	off()
	a.queued.Store(false)
	h.Published("a/")
	h.Published("b/z")
	if a.queued.Load() || !exact.queued.Load() || !b.queued.Load() {
		t.Fatal("bad detach")
	}
}
