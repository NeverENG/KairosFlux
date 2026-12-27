package storage

import "encoding/binary"

// mergeKeys keeps a replayable stream for Bloom construction. Fixed pages
// avoid growing a pointer array or keeping the iterator's key objects live.
// Every record fits in a single page, including oversized keys.
type mergeKeys struct {
	pages [][]byte
}

func (m *mergeKeys) add(key []byte) {
	n := len(key) + binary.MaxVarintLen32
	i := len(m.pages) - 1
	if i < 0 || cap(m.pages[i])-len(m.pages[i]) < n {
		size := 64 << 10
		if i < 0 {
			size = 4096
		}
		m.pages = append(m.pages, make([]byte, 0, max(n, size)))
		i++
	}
	page := binary.AppendUvarint(m.pages[i], uint64(len(key)))
	m.pages[i] = append(page, key...)
}

func (m *mergeKeys) all(yield func([]byte) bool) {
	for _, page := range m.pages {
		for len(page) > 0 {
			size, n := binary.Uvarint(page)
			page = page[n:]
			if !yield(page[:size:size]) {
				return
			}
			page = page[size:]
		}
	}
}
