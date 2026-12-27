package storage

import (
	"bytes"
	"fmt"
	"reflect"
	"slices"
	"testing"
)

func TestMergeKeysReplay(t *testing.T) {
	keys := [][]byte{nil, {}, bytes.Repeat([]byte{0}, 127), bytes.Repeat([]byte{1}, 128), bytes.Repeat([]byte{2}, 1<<17)}
	for i := range 10000 {
		keys = append(keys, fmt.Appendf(nil, "profile/%07d:v%020d", i, i))
	}
	var m mergeKeys
	for _, k := range keys {
		src := bytes.Clone(k)
		m.add(src)
		clear(src)
	}
	for _, limit := range []int{1, 4, len(keys), len(keys)} {
		seen := 0
		for k := range m.all {
			if !bytes.Equal(k, keys[seen]) || cap(k) != len(k) {
				t.Fatal(seen)
			}
			seen++
			if seen == limit {
				break
			}
		}
		if seen != limit {
			t.Fatal(seen)
		}
	}
}

func TestMergeKeysBloom(t *testing.T) {
	for _, family := range []string{"shared", "distinct", "binary"} {
		t.Run(family, func(t *testing.T) {
			var keys [][]byte
			var packed mergeKeys
			for i := range 8192 {
				prefix := i
				if family == "shared" {
					prefix = i / 4096
				}
				key := fmt.Appendf(nil, "user%05d:member%05d", prefix, i)
				if family == "binary" {
					key = append(key, byte(i))
				}
				keys = append(keys, key)
				packed.add(key)
			}
			got := bloomForKeys(packed.all, len(keys))
			want := buildTableBloom(keys)
			if !reflect.DeepEqual(got, want) {
				t.Fatal("filter differs from flush")
			}
			if (got.sep != DefaultNamespaceSep) != (family == "distinct") {
				t.Fatal("unexpected partitioning")
			}
			decoded, err := DecodePartitionedBloom(got.Encode(), len(keys), defaultBloomFPRate)
			if err != nil {
				t.Fatal(err)
			}
			for i, k := range keys {
				if !decoded.MayContain(k) {
					t.Fatal(i)
				}
			}
			if !slices.IsSortedFunc(keys, bytes.Compare) {
				t.Fatal("fixture order")
			}
		})
	}
}
