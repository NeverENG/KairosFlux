package semantic

import (
	"bytes"
	"encoding/json"
	"maps"
	"testing"
	"unicode/utf8"
)

// Compare the complete adapter with the streaming decoder, including duplicate
// rejection, escaped paths and lexical identity of numbers.
func FuzzKVObject(f *testing.F) {
	for _, s := range []string{
		`{}`, ` { "":null,"a/b~":false,"t":true, "用户": "张,三:四"} `,
		`{"n":-1.20e+30,"id":9007199254740993,"code":"001"}`,
		`{"n":1,"n":2}`, `{"n":1,"\u006e":2}`, `{"x":"a\"b"}`,
		`{"id":{},"arr":[{"x":1}]}`, `{"k":"}","v":"",",":":"}`,
	} {
		f.Add([]byte(s))
	}
	f.Fuzz(func(t *testing.T, p []byte) {
		if !utf8.Valid(p) || !json.Valid(p) {
			return
		}
		want := map[string]Scalar{"key/0": {"segment", "k"}}
		d := json.NewDecoder(bytes.NewReader(p))
		d.UseNumber()
		err := walk(d, "value", want, 0)
		_, got, gotErr := decodeKV("", "k", p)
		if (err != nil) != (gotErr != nil) || err == nil && !maps.Equal(got, want) {
			t.Fatalf("got %#v %v, want %#v %v", got, gotErr, want, err)
		}
	})
}

func BenchmarkKVFields(b *testing.B) {
	for name, input := range map[string]string{
		"flat":   `{"owner":"M500001","region":"east"}`,
		"mixed":  `{"price":1.20e+30,"count":9007199254740993,"ok":true,"other":null}`,
		"nested": `{"meta":{"name":"a\"b"},"tags":[1,2]}`,
	} {
		b.Run(name, func(b *testing.B) {
			raw := []byte(input)
			b.ReportAllocs()
			for b.Loop() {
				if _, _, err := decodeKV("profiles", "profile/0500001", raw); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
