package a2a

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http/httptest"
	"strings"
	"testing"
)

// Keep compatibility with the former nested JSON encoding, including
// escaped identifiers, arbitrary skill output and numbers beyond float64.
func TestStructuredMessageEncoding(t *testing.T) {
	const cid = "客户<&>\n"
	data := json.RawMessage(`{"id":9007199254740993,"topic":"<画像>","info":null}`)
	for _, v := range []any{invocation{Input: data, Skill: "a&b"}, data, struct{ Proof string }{"签名\u2028"}, nil} {
		raw, err := json.Marshal(v)
		if err != nil {
			t.Fatal(err)
		}
		expected, err := json.Marshal(map[string]message{"message": {ID: "id", ContextID: cid, Role: "ROLE_AGENT", Parts: []part{{MediaType: "application/json", Data: raw}}}})
		if err != nil {
			t.Fatal(err)
		}
		got, err := encodeMessage("id", cid, "ROLE_AGENT", v)
		if err != nil || !bytes.Equal(expected, got) {
			t.Fatalf("%s != %s: %v", got, expected, err)
		}
	}
}

func TestResponseReservation(t *testing.T) {
	const limit = 64 << 10
	for _, size := range []int64{-1, 0, 512, 513, 2048, limit, limit + 100, 1 << 50} {
		for _, n := range []int{0, 1024, limit, limit + 100} {
			body := strings.Repeat("a", n)
			got, err := readResponse(strings.NewReader(body), size, limit)
			if err != nil || string(got) != body[:min(n, limit+1)] {
				t.Fatal(size, n, len(got), err)
			}
		}
	}
	r := io.MultiReader(strings.NewReader(strings.Repeat("x", 1024)), brokenReply{})
	if _, err := readResponse(r, 1024, limit); !errors.Is(err, io.ErrUnexpectedEOF) {
		t.Fatal(err)
	}
}

type brokenReply struct{}

func (brokenReply) Read([]byte) (int, error) { return 0, io.ErrUnexpectedEOF }

func TestLargeReplyAndEncodingFailure(t *testing.T) {
	for _, n := range []int{-1, 4096, 65536} {
		t.Run(fmt.Sprint(n), func(t *testing.T) {
			skill := Skill{ID: "page", Name: "page", Description: "test", Tags: []string{"test"}, Run: func(context.Context, json.RawMessage) (any, error) {
				if n < 0 {
					return make(chan int), nil
				}
				return strings.Repeat("x", n), nil
			}}
			h, err := NewHandler("http://localhost", "pages", "test", skill)
			if err != nil {
				t.Fatal(err)
			}
			srv := httptest.NewServer(h)
			defer srv.Close()
			var got string
			err = Call(t.Context(), srv.Client(), srv.URL, "page", struct{}{}, &got)
			switch n {
			case -1:
				if err == nil || !strings.Contains(err.Error(), "500") || got != "" {
					t.Fatal("encoding failure", err)
				}
			case 4096:
				if err != nil || len(got) != n {
					t.Fatal("large reply", len(got), err)
				}
			default:
				if err == nil || got != "" {
					t.Fatal("oversized reply accepted")
				}
			}
		})
	}
}
