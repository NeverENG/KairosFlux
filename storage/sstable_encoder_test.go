package storage

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"testing"
)

// Reproduce the original data section independently of the streaming writer.
// A single namespace keeps the Bloom trailer deterministic for byte comparison.
func TestTableEncoderCompatibility(t *testing.T) {
	var ref bytes.Buffer
	var blocks []blockMeta
	var keys, values [][]byte
	for i := 0; i < 2*SSTableBlockSize+1; i++ {
		k := []byte(fmt.Sprintf("member:%03d", i))
		v := []byte("value")
		switch i {
		case 0, 64:
			v = nil
		case 1, 65:
			v = []byte{}
		case 63:
			v = bytes.Repeat([]byte("x"), 128<<10)
		}
		keys = append(keys, k)
		values = append(values, v)
		if i%SSTableBlockSize == 0 {
			blocks = append(blocks, blockMeta{blockOffset: int64(ref.Len())})
		}
		blocks[len(blocks)-1].lastKey = k
		binary.Write(&ref, binary.BigEndian, uint32(len(k)))
		ref.Write(k)
		n := uint32(len(v))
		if v == nil {
			n = tombstoneValLen
		}
		binary.Write(&ref, binary.BigEndian, n)
		ref.Write(v)
	}
	offset := int64(ref.Len())
	if _, err := writeTail(&ref, blocks, keys, offset); err != nil {
		t.Fatal(err)
	}
	for _, hint := range []int{0, 1, len(keys)} {
		var got bytes.Buffer
		enc := newTableEncoder(&got, hint)
		for i, k := range keys {
			if err := enc.row(k, values[i]); err != nil {
				t.Fatal(err)
			}
		}
		if _, err := enc.finish(nil); err != nil {
			t.Fatal(err)
		}
		if enc.offset != offset || !bytes.Equal(got.Bytes(), ref.Bytes()) {
			t.Fatal(hint, enc.offset, offset, got.Len(), ref.Len())
		}
	}
}

func TestTableEncoderErrors(t *testing.T) {
	// Force repeated drains, including a nil value immediately after a header.
	write := func(dst io.Writer) error {
		enc := newTableEncoder(dst, 1)
		for _, v := range [][]byte{bytes.Repeat([]byte("v"), 4084), nil, {}, bytes.Repeat([]byte("z"), 9000)} {
			if err := enc.row([]byte("k"), v); err != nil {
				return err
			}
		}
		_, err := enc.finish(nil)
		return err
	}
	var buf bytes.Buffer
	if err := write(&buf); err != nil {
		t.Fatal(err)
	}
	for _, limit := range []int{0, 4095, 4096, 8191, 8192, 13000, buf.Len() - 1} {
		if err := write(&failingWriter{limit: limit}); !errors.Is(err, errDiskFull) {
			t.Fatal(limit, err)
		}
	}
}
