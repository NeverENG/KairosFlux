package storage

import (
	"fmt"
	"os"
	"reflect"
	"testing"
)

func TestSeekPinnedSources(t *testing.T) {
	opts := testOptions(t)
	opts.MaxCompactionSize = 2
	e := NewEngine(opts)
	defer e.Close()
	key := func(i int) string { return fmt.Sprintf("key/%04d", i) }
	var base []LogEntry
	for i := 0; i < 2048; i++ {
		base = append(base, entry(key(i), "base"))
	}
	for _, rows := range [][]LogEntry{base, {tomb(key(640)), entry(key(641), "new"), entry(key(2000), "new")}} {
		if err := e.sst.WriteToSSTable(rows); err != nil {
			t.Fatal(err)
		}
	}
	for _, i := range []int{0, 400, 645, 1536, 2000} {
		if err := e.Put([]byte(key(i)), []byte("mem")); err != nil {
			t.Fatal(err)
		}
	}
	if err := e.Delete([]byte(key(1535))); err != nil {
		t.Fatal(err)
	}
	var seen []string
	err := e.ScanRangeSeek([]byte(key(0)), []byte(key(2000)), func(k, v []byte) ([]byte, bool) {
		seen = append(seen, string(k)+"="+string(v))
		switch len(seen) {
		case 1:
			e.CompactSSTable(0) // discard old paths after the scan has acquired references
			if err := e.Put([]byte(key(2000)), []byte("later")); err != nil {
				t.Fatal(err)
			}
			return []byte(key(640)), true
		case 2:
			return []byte(key(639)), true // no rewind
		case 3:
			return []byte(key(645)), true
		case 4:
			return []byte(key(1535)), true
		case 5:
			return []byte(key(2000)), true
		default:
			return []byte(key(3000)), true
		}
	})
	want := []string{"key/0000=mem", "key/0641=new", "key/0642=base", "key/0645=mem", "key/1536=mem", "key/2000=mem"}
	if err != nil || !reflect.DeepEqual(seen, want) {
		t.Fatal(seen, err)
	}
	if got, err := e.Get([]byte(key(2000))); err != nil || string(got) != "later" {
		t.Fatal(string(got), err)
	}
}

func TestSeekChecksDestination(t *testing.T) {
	e := NewEngine(testOptions(t))
	defer e.Close()
	var rows []LogEntry
	for i := 0; i < 256; i++ {
		rows = append(rows, entry(fmt.Sprintf("%03d", i), "v"))
	}
	if err := e.sst.WriteToSSTable(rows); err != nil {
		t.Fatal(err)
	}
	path := e.sst.Metas()[0].Filepath
	f, err := os.OpenFile(path, os.O_WRONLY, 0)
	if err != nil {
		t.Fatal(err)
	}
	// Corrupt the destination block's first key length.
	_, err = f.WriteAt([]byte{255, 255, 255, 255}, e.sst.getBlockIndex(path).entries[2].BlockOffset)
	f.Close()
	if err != nil {
		t.Fatal(err)
	}
	calls := 0
	err = e.ScanRangeSeek(nil, nil, func(k, v []byte) ([]byte, bool) {
		calls++
		return []byte("128"), true
	})
	if calls != 1 || err == nil {
		t.Fatal(calls, err)
	}
}
