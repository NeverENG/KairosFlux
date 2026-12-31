package belief

import (
	"context"
	"slices"

	"github.com/ChronoBrew/KairosFlux/evidence"
)

// CaseRevision groups changes from one parent to one child. Open Revision
// or Parent and call Explain for the corresponding evidence. At the root
// Parent is empty and the first observed verdicts have an empty Before.
type CaseRevision struct {
	Revision, Parent string
	Changes          []VerdictChange
}

// HistoryPage is newest first. Open Next to resume with the same case keys.
// A nonempty Next means the traversal budget was reached, even when none
// of the inspected revisions changed the requested verdicts.
type HistoryPage struct {
	Revisions []CaseRevision
	Next      string
}

// CaseHistory follows only this belief's verified parent chain. The limit
// counts revisions inspected, including unchanged ones. Removed cases can
// be queried after they disappear. Missing keys never imply Unknown.
func (b *Belief) CaseHistory(ctx context.Context, keys []string, limit int) (HistoryPage, error) {
	if b == nil || len(keys) == 0 || limit < 1 {
		return HistoryPage{}, ErrInvalid
	}
	if err := ctx.Err(); err != nil {
		return HistoryPage{}, err
	}
	keys = slices.Clone(keys)
	slices.Sort(keys)
	keys = slices.Compact(keys)
	for _, key := range keys {
		if !valid(key) {
			return HistoryPage{}, ErrInvalid
		}
	}
	open := evidence.OpenSequence(b.store)
	resolve := func(id string) (*evidence.Snapshot, error) { return open(ctx, id) }
	var page HistoryPage
	for ; limit > 0; limit-- {
		if err := ctx.Err(); err != nil {
			return HistoryPage{}, err
		}
		parent, ok, err := b.previous(ctx, resolve)
		if err != nil {
			return HistoryPage{}, err
		}
		rev := CaseRevision{Revision: b.ID(), Parent: b.ParentID()}
		for _, key := range keys {
			if err := ctx.Err(); err != nil {
				return HistoryPage{}, err
			}
			var before Verdict
			if ok {
				before = parent.rec.Trials[key].Verdict
			}
			after := b.rec.Trials[key].Verdict
			if before != after {
				rev.Changes = append(rev.Changes, VerdictChange{Key: key, Before: before, After: after})
			}
		}
		if len(rev.Changes) > 0 {
			page.Revisions = append(page.Revisions, rev)
		}
		if !ok {
			return page, nil
		}
		b = parent
	}
	page.Next = b.ID()
	return page, nil
}
