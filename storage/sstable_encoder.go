package storage

import (
	"bufio"
	"encoding/binary"
	"fmt"
	"io"
	"math"
	"slices"
)

// Flush and compaction use the same on-disk row format. Only the Bloom
// keys and block boundaries survive a row. Values stream through a bounded
// buffer, including rows larger than that buffer.
type tableEncoder struct {
	out    *bufio.Writer
	header [4]byte
	offset int64
	blocks []blockMeta
	count  int
	first  []byte
	keys   [][]byte // flush entries remain live for the duration of encoding
	merged mergeKeys
}

// A zero hint means the row count is unknown until the merge completes.
func newTableEncoder(dst io.Writer, hint int) *tableEncoder {
	size := 64 << 10
	if hint > 0 && hint <= SSTableBlockSize {
		size = 4096
	}
	return &tableEncoder{
		out:    bufio.NewWriterSize(dst, size),
		keys:   initialKeys(hint),
		blocks: make([]blockMeta, 0, (hint+SSTableBlockSize-1)/SSTableBlockSize),
	}
}

func initialKeys(hint int) [][]byte {
	if hint == 0 {
		return nil
	}
	return make([][]byte, 0, hint)
}

func (e *tableEncoder) row(key, value []byte) error {
	if uint64(len(key)) > math.MaxUint32 || uint64(len(value)) >= uint64(tombstoneValLen) {
		return fmt.Errorf("storage: SSTable row length out of range")
	}
	if e.count%SSTableBlockSize == 0 {
		e.blocks = append(e.blocks, blockMeta{blockOffset: e.offset})
	}
	e.blocks[len(e.blocks)-1].lastKey = key
	if e.count == 0 {
		e.first = key
	}
	e.count++
	if e.keys == nil {
		e.merged.add(key)
	} else {
		e.keys = append(e.keys, key)
	}

	// bufio retains the first error through the final Write, even for an
	// empty value. Only nil encodes a tombstone.
	binary.BigEndian.PutUint32(e.header[:], uint32(len(key)))
	e.out.Write(e.header[:])
	e.out.Write(key)
	size := uint32(len(value))
	if value == nil {
		size = tombstoneValLen
	}
	binary.BigEndian.PutUint32(e.header[:], size)
	e.out.Write(e.header[:])
	if _, err := e.out.Write(value); err != nil {
		return err
	}
	e.offset += 8 + int64(len(key)) + int64(len(value))
	return nil
}

// The logical data length is the index start even when the last block is
// still buffered. Never publish either file until the entire tail drains.
func (e *tableEncoder) finish(terms *termWriter) (*PartitionedBloom, error) {
	keys := slices.Values(e.keys)
	if e.keys == nil {
		keys = e.merged.all
	}
	pb, err := writeIndexedTail(e.out, e.blocks, bloomForKeys(keys, e.count), e.offset, terms)
	e.merged = mergeKeys{}
	if err != nil {
		return nil, err
	}
	if err := e.out.Flush(); err != nil {
		return nil, fmt.Errorf("flush SSTable: %w", err)
	}
	return pb, nil
}
