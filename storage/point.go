package storage

import (
	"encoding/binary"
	"hash/crc32"
)

type blockKind uint8

const (
	wholeBlock blockKind = iota
	pointIndex
	pointRow
)

// For large blocks keep eight bytes per record in the same bounded LRU.
// A fingerprint routes a read only. A collision reads the entire block,
// and even an unambiguous hint must pass searchData's full key check.
func pointOffsets(data []byte) []byte {
	offsets := make([]byte, 0, SSTableBlockSize*8)
	size := len(data)
	for len(data) > 0 {
		key, _, rest, err := splitRecord(data)
		if err != nil || len(offsets) >= SSTableBlockSize*8 {
			return nil
		}
		offsets = binary.LittleEndian.AppendUint32(offsets, crc32.ChecksumIEEE(key))
		offsets = binary.LittleEndian.AppendUint32(offsets, uint32(size-len(rest)))
		data = rest
	}
	return offsets
}

func pointRange(offsets, key []byte) (int64, int64) {
	hash := crc32.ChecksumIEEE(key)
	var lo, hi, prev int64
	for len(offsets) >= 8 {
		end := int64(binary.LittleEndian.Uint32(offsets[4:]))
		if binary.LittleEndian.Uint32(offsets) == hash {
			if hi != 0 {
				return 0, 0
			}
			lo, hi = prev, end
		}
		prev = end
		offsets = offsets[8:]
	}
	return lo, hi
}

func (ss *SSTable) searchLargeBlock(path string, key []byte, start, end int64) ([]byte, bool, error) {
	index := blockCacheKey{path: path, offset: start, kind: pointIndex}
	offsets, ok := ss.blocks.lookup(index)
	if ok {
		lo, hi := pointRange(offsets, key)
		if hi > lo && hi <= end-start {
			row := blockCacheKey{path: path, offset: start + lo, kind: pointRow}
			buf, hit := ss.blocks.lookup(row)
			if !hit {
				var err error
				buf, err = ss.readExtent(path, start+lo, start+hi)
				if err != nil {
					return nil, false, err
				}
				ss.blocks.store(row, buf)
			}
			if v, found, err := searchData(buf, key); found || err != nil {
				return v, found, err
			}
		}
	}
	buf, err := ss.readExtent(path, start, end)
	if err != nil {
		return nil, false, err
	}
	if !ok {
		ss.blocks.store(index, pointOffsets(buf))
	}
	return searchData(buf, key)
}

func (ss *SSTable) readExtent(path string, start, end int64) ([]byte, error) {
	f, err := ss.openRef(path)
	if err != nil {
		return nil, err
	}
	defer ss.closeRef(path)
	buf := make([]byte, end-start)
	_, err = f.ReadAt(buf, start)
	return buf, err
}
