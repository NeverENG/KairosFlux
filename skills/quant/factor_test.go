package quant

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"strings"
	"testing"
	"time"

	kf "github.com/ChronoBrew/KairosFlux"
	"github.com/ChronoBrew/KairosFlux/a2a"
	"github.com/ChronoBrew/KairosFlux/internal/researchdata"
)

// Exercise real Kair v2 reads, including the different not-found and error paths.
func TestFactorEvidence(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	port := ln.Addr().(*net.TCPAddr).Port
	ln.Close()
	engine, err := kf.Serve(kf.Options{DataDir: t.TempDir(), Port: port})
	if err != nil {
		t.Fatal(err)
	}
	defer engine.Close()
	store := researchdata.NewV2Store(engine.Addr(), 3*time.Second)
	defer store.Close()
	skill := FactorEvidence(store)
	put := func(key, value string, ts int64) {
		t.Helper()
		if _, err := engine.PutVersioned(key, []byte(value), ts, "engine", 1); err != nil {
			t.Fatal(err)
		}
	}
	read := func(ts int64) report {
		t.Helper()
		out, err := skill.Run(context.Background(), json.RawMessage(fmt.Sprintf(`{"factor":"mom","asOfNanos":"%d"}`, ts)))
		if err != nil {
			t.Fatal(err)
		}
		return out.(report)
	}
	put("evidence:factor:mom:e", `{"from":"mom","to":"e"}`, 2)
	put("evidence:factor:mom:e", `{"from":"mom","to":"e"}`, 3)
	put("strategy:index:e", `{"verdict":{"fingerprint":"e","level":"first","artifact_path":"/private/file","hypothesis_summary":"momentum"}}`, 4)
	put("strategy:index:e", `{"verdict":{"fingerprint":"e","level":"second"}}`, 5)
	if v := read(1); v.Coverage != "unknown" || v.LinkCount != 0 {
		t.Fatal(v)
	}
	if v := read(3); v.Coverage != "partial" || v.LinkCount != 1 || v.Experiments[0].Found {
		t.Fatal(v)
	}
	v := read(4)
	b, _ := json.Marshal(v)
	if v.Coverage != "linked" || v.Experiments[0].Level != "first" || strings.Contains(string(b), "private") || !strings.Contains(string(b), `"asOfNanos":"4"`) {
		t.Fatal(string(b))
	}
	if v := read(5); v.Experiments[0].Level != "second" {
		t.Fatal(v)
	}
	for i := 0; i < 32; i++ {
		id := fmt.Sprintf("x%02d", i)
		put("evidence:factor:mom:"+id, `{"from":"mom","to":"`+id+`"}`, 6)
	}
	if v := read(6); !v.Truncated || v.Coverage != "partial" || v.LinkCount != 33 || len(v.Experiments) != 32 || v.Experiments[31].Fingerprint != "x30" {
		t.Fatal(v)
	}
	put("strategy:index:e", `{"verdict":{"fingerprint":"wrong"}}`, 7)
	if _, err := skill.Run(context.Background(), json.RawMessage(`{"factor":"mom"}`)); err == nil {
		t.Fatal("accepted mismatched record")
	}
}

func TestInvalidInputsNeverReadStorage(t *testing.T) {
	skill := FactorEvidence(nil)
	for _, input := range []string{`{}`, `{"factor":"a:b"}`, `{"factor":"x","asOfNanos":0}`, `{"factor":"x","asOfNanos":"-1"}`, `{"factor":"x","asOfNanos":"9223372036854775807"}`, `{"factor":"x","unknown":1}`} {
		if _, err := skill.Run(context.Background(), json.RawMessage(input)); !errors.Is(err, a2a.ErrInvalidInput) {
			t.Errorf("%s: %v", input, err)
		}
	}
}
