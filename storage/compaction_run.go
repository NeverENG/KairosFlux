package storage

// A replacement inherits the publication position of its last input.
// Crossing a different level could move an older value past an intervening
// tombstone. Only combine neighbors in the immutable publication order.
// Pick the oldest eligible run so newer flushes cannot starve older files.
func compactionRun(tables []*SSTableMeta, level, threshold int, background bool) []*SSTableMeta {
	// Background work must reduce the file count even if configured
	// with a threshold of one. Explicit promotion remains available.
	if background {
		threshold = max(threshold, 2)
	}
	for i := 0; i < len(tables); {
		if tables[i].Level != level {
			i++
			continue
		}
		first := i
		for i < len(tables) && tables[i].Level == level {
			i++
			if background && i-first == threshold {
				return tables[first:i:i]
			}
		}
		if i-first >= threshold {
			return tables[first:i:i]
		}
	}
	return nil
}
