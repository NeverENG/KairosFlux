// Package fold composes ordered finite-state transitions. Each consumed
// position advances the state by one. Independent lanes share a row axis.
package fold

import (
	"encoding/json"
	"errors"
	"slices"
)

var ErrInvalid = errors.New("fold: invalid transition table")

// Paths[lane][entry] lists increasing zero-based offsets relative to this span.
type Table struct {
	Rows  int
	Paths [][][]int
}

func (t Table) valid() bool {
	if t.Rows < 1 || len(t.Paths) == 0 || len(t.Paths) > 8 {
		return false
	}
	for _, lane := range t.Paths {
		if len(lane) < 2 || len(lane) > 65 {
			return false
		}
		for entry, path := range lane {
			if len(path) >= len(lane)-entry {
				return false
			}
			last := -1
			for _, p := range path {
				if p <= last || p >= t.Rows {
					return false
				}
				last = p
			}
		}
	}
	return true
}

func Decode(raw []byte) (Table, error) {
	var t Table
	if len(raw) > MaxBytes || json.Unmarshal(raw, &t) != nil || !t.valid() {
		return Table{}, ErrInvalid
	}
	return t, nil
}

const MaxBytes = 1 << 20

func (t Table) Encode() ([]byte, error) {
	if !t.valid() {
		return nil, ErrInvalid
	}
	b, err := json.Marshal(t)
	if len(b) > MaxBytes {
		return nil, ErrInvalid
	}
	return b, err
}

// Then composes adjacent spans. Empty paths are always encoded as nil.
func (t Table) Then(right Table) (Table, error) {
	if !t.valid() || !right.valid() || len(t.Paths) != len(right.Paths) || t.Rows+right.Rows < t.Rows {
		return Table{}, ErrInvalid
	}
	out := Table{Rows: t.Rows + right.Rows, Paths: make([][][]int, len(t.Paths))}
	for i, lane := range t.Paths {
		if len(lane) != len(right.Paths[i]) {
			return Table{}, ErrInvalid
		}
		out.Paths[i] = make([][]int, len(lane))
		for j, left := range lane {
			var path []int
			if len(left) > 0 {
				path = slices.Clone(left)
			}
			for _, pos := range right.Paths[i][j+len(left)] {
				path = append(path, t.Rows+pos)
			}
			out.Paths[i][j] = path
		}
	}
	return out, nil
}
