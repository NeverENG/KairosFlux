package attribution

import (
	"encoding/json"
	"errors"
	"strings"
	"testing"

	"github.com/ChronoBrew/KairosFlux/evidence"
	"github.com/ChronoBrew/KairosFlux/internal/temporal"
)

// No write implementation: a read that tried to move the cursor would panic.
type incompleteJournal struct {
	evidence.Archive
	head, ack, old evidence.Version
	reads          int
}

func (j *incompleteJournal) CurrentVersion(k string) (evidence.Version, bool, error) {
	v := j.head
	if strings.Contains(k, ":ack:") {
		v = j.ack
	}
	v.LogicalKey = k
	return v, v.Seq != 0, nil
}

func (j *incompleteJournal) GetVersion(k string, n uint64) (evidence.Version, bool, error) {
	j.reads++
	v := j.old
	v.LogicalKey = k
	return v, v.Seq != 0, nil
}

func TestFeedPublicationBoundaries(t *testing.T) {
	ctx := t.Context()
	journal := &incompleteJournal{}
	f := Feed{Name: "test", Store: journal}
	version := func(n uint64, p []byte) evidence.Version {
		return evidence.Version{Seq: n, Payload: p, PersistedHash: temporal.HashPayload(p)}
	}
	header := func(n uint64, prev string) evidence.Version {
		raw, err := json.Marshal(publication{Contract: strings.Repeat("a", 64), Previous: prev, Checkpoint: strings.Repeat("b", 64)})
		if err != nil {
			t.Fatal(err)
		}
		return version(n, raw)
	}
	check := func(want error, reads int) {
		t.Helper()
		journal.reads = 0
		d, err := f.Next(ctx, "subscriber", Bindings{})
		if d != nil || !errors.Is(err, want) || journal.reads != reads {
			t.Fatal(d, err, journal.reads)
		}
	}
	journal.old = header(1, "")
	check(nil, 0) // Physical version exists without a published pointer.
	journal.head = journal.old
	journal.ack = version(1, journal.head.Payload[:64])
	check(ErrFeed, 0)
	journal.ack = version(1, []byte(strings.Repeat("b", 64)))
	check(nil, 0)
	journal.head = evidence.Version{}
	check(ErrFeed, 0)
	journal.head = header(2, strings.Repeat("c", 64))
	check(ErrFeed, 0) // Parent does not match the acknowledged checkpoint.
	journal.ack = evidence.Version{}
	journal.old = evidence.Version{}
	check(ErrFeed, 1) // A gap cannot be skipped to reach the published head.
	journal.old = header(1, "")
	journal.old.Payload[0] ^= 1
	check(ErrFeed, 1)
	journal.old = header(2, "")
	check(ErrFeed, 1)
	journal.head.Payload[0] ^= 1
	check(ErrFeed, 0)
}
