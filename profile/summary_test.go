package profile

import (
	"errors"
	"reflect"
	"slices"
	"strings"
	"testing"
)

// Enumerate every completion, then every allowed start of the subsequence.
// This oracle does not use transfer tables, greedy matching, or merging.
func oracle(input, pattern string) Truth {
	if i := slices.Index([]byte(input), byte('?')); i >= 0 {
		var first Truth
		for _, token := range []string{"V", "S", "X"} {
			v := oracle(input[:i]+token+input[i+1:], pattern)
			if first != "" && v != first {
				return Unknown
			}
			first = v
		}
		return first
	}
	if pattern == "" {
		return True
	}
	for i := 0; i < len(input); i++ {
		if input[i] == pattern[0] && oracle(input[i+1:], pattern[1:]) == True {
			return True
		}
	}
	return False
}

func sequence(input, pattern string) *Plan {
	p := &Plan{input: Input{Complete: true}, revision: pattern}
	for _, token := range pattern {
		p.steps = append(p.steps, string(token))
	}
	for i, token := range input {
		e := Event{Kind: string(token)}
		if token == '?' {
			e = Event{Unknown: true}
		}
		p.rows = append(p.rows, observation{event: e, ref: Ref{Seq: uint64(i + 1)}})
	}
	return p
}

func must[T any](v T, err error) T {
	if err != nil {
		panic(err)
	}
	return v
}

func TestEverySplitAndCompletion(t *testing.T) {
	// 364 strings per pattern, including the empty input and repeated wildcards.
	var visit func(string)
	visit = func(input string) {
		n := len(input)
		for _, pattern := range []string{"S", "SV", "VSV", "SSV"} {
			p := sequence(input, pattern)
			full := must(p.Summarize(0, n))
			result := must(full.Result())
			if !reflect.DeepEqual(result, must(p.Replay())) {
				t.Fatal("summary differs from replay")
			}
			if want := oracle(input, pattern); result.Value != want {
				t.Fatalf("%s / %s: %+v want %s", input, pattern, result, want)
			}
			for _, path := range [][]Match{result.Certain, result.Possible} {
				var prev uint64
				for index, step := range path {
					pos := step.Ref.Seq
					if pos <= prev || pos > uint64(n) || step.Step != string(pattern[index]) || step.Assumed != (input[pos-1] == '?') || (!step.Assumed && input[pos-1] != pattern[index]) {
						t.Fatalf("bad witness %s / %s: %+v", input, pattern, path)
					}
					prev = pos
				}
			}
			for _, step := range result.Certain {
				if step.Assumed {
					t.Fatal("assumption in certain proof")
				}
			}
			for i := 0; i <= n; i++ {
				for j := i; j <= n; j++ {
					a, b, c := must(p.Summarize(0, i)), must(p.Summarize(i, j)), must(p.Summarize(j, n))
					left := must(must(a.Then(b)).Then(c))
					right := must(a.Then(must(b.Then(c))))
					for _, got := range []Summary{left, right} {
						for entry, expect := range full.exits {
							actual := got.exits[entry]
							if !slices.Equal(actual.certain, expect.certain) || !slices.Equal(actual.possible, expect.possible) {
								t.Fatalf("split %q at %d/%d entry %d: %+v want %+v", input, i, j, entry, actual, expect)
							}
						}
					}
				}
			}
		}
		if n < 5 {
			for _, token := range []string{"V", "S", "?"} {
				visit(input + token)
			}
		}
	}
	visit("")
}

func TestCoverage(t *testing.T) {
	p := sequence("VSV", "VSV")
	a := must(p.Summarize(0, 2))
	for _, r := range []Summary{a, must(p.Summarize(1, 3)), must(p.Summarize(3, 3)), must(sequence("VSV", "VSV").Summarize(2, 3)), {}} {
		if _, err := a.Then(r); !errors.Is(err, ErrCoverage) {
			t.Fatal("accepted overlap, gap or wrong plan")
		}
	}
	if _, err := a.Result(); !errors.Is(err, ErrCoverage) {
		t.Fatal("partial result")
	}
	for _, bounds := range [][2]int{{-1, 0}, {2, 1}, {1, 4}} {
		if _, err := p.Summarize(bounds[0], bounds[1]); !errors.Is(err, ErrCoverage) {
			t.Fatal(bounds)
		}
	}
	for _, test := range []struct {
		input string
		want  Truth
	}{{"VSV", True}, {"VS", Unknown}, {"", Unknown}} {
		incomplete := sequence(test.input, "VSV")
		incomplete.input.Complete = false
		if v := must(must(incomplete.Summarize(0, len(test.input))).Result()); v.Value != test.want || v.Complete {
			t.Fatal(v)
		}
	}
}

type memory map[string]Version

func (m memory) GetVersion(key string, seq uint64) (Version, bool, error) {
	v, ok := m[key]
	return v, ok, nil
}

func TestManifest(t *testing.T) {
	group := Group{"factor:1", "dataset:3"}
	m := memory{}
	in := Input{Group: group, From: 1, Until: 3, Complete: true}
	for _, k := range []string{"report", "freeze"} {
		payload := []byte(k)
		m[k] = Version{LogicalKey: k, Seq: 1, Payload: payload}
		in.Refs = append(in.Refs, Pin(k, 1, payload))
	}
	def := Definition{Revision: "review/v1", Steps: []string{"freeze", "report"}, Decode: func(b []byte) (Event, error) {
		e := Event{At: 1, Group: group, Kind: string(b)}
		if e.Kind == "report" {
			e.Order = 1
		}
		return e, nil
	}}
	p := must(Load(m, def, in))
	// Deliberately mutate the caller's slices and the returned proof.
	copyIn := p.Input()
	copyIn.Refs[0].Key = "changed"
	def.Steps[0] = "changed"
	s := must(p.Summarize(0, 2))
	got := must(s.Result())
	if got.Value != True || !reflect.DeepEqual(got.Certain, []Match{{Ref: in.Refs[1], Step: "freeze"}, {Ref: in.Refs[0], Step: "report"}}) {
		t.Fatal(got)
	}
	got.Certain[0].Step = "changed"
	if must(s.Result()).Certain[0].Step != "freeze" {
		t.Fatal("mutable witness")
	}
	for _, test := range []struct {
		edit func(*Input)
		want error
	}{
		{func(i *Input) { i.Group.Object = "dataset:4" }, ErrInvalidInput},
		{func(i *Input) { i.From = 2 }, ErrInvalidInput},
		{func(i *Input) { i.Until = 1; i.From = 0 }, ErrInvalidInput},
		{func(i *Input) { i.Refs[1] = i.Refs[0] }, ErrInvalidInput},
		{func(i *Input) { i.Refs[0].Key = "missing" }, ErrEvidence},
		{func(i *Input) { i.Refs[0].Seq = 2 }, ErrEvidence},
		{func(i *Input) { i.Refs[0].PayloadHash = "wrong" }, ErrEvidence},
	} {
		invalid := p.Input()
		test.edit(&invalid)
		if _, err := Load(m, def, invalid); !errors.Is(err, test.want) {
			t.Fatalf("%+v: %v", invalid, err)
		}
	}
	def.Decode = func([]byte) (Event, error) { return Event{Group: group, At: 1, Kind: "x"}, nil }
	if _, err := Load(m, def, in); !errors.Is(err, ErrInvalidInput) {
		t.Fatal("tie must not invent order")
	}
}

// BenchmarkProfile compares CPU work after loading an immutable manifest.
// Reuse excludes building the two inputs. Missing final V forces a full scan.
func BenchmarkProfile(b *testing.B) {
	p := sequence("VS"+strings.Repeat("X", 4094), "VSV")
	a := must(p.Summarize(0, 2048))
	c := must(p.Summarize(2048, 4096))
	b.Run("replay", func(b *testing.B) {
		for b.Loop() {
			if must(p.Replay()).Value != False {
				b.Fatal("wrong verdict")
			}
		}
	})
	b.Run("build", func(b *testing.B) {
		for b.Loop() {
			if must(p.Summarize(0, 4096)).until != 4096 {
				b.Fatal("incomplete")
			}
		}
	})
	b.Run("reuse", func(b *testing.B) {
		for b.Loop() {
			if must(must(a.Then(c)).Result()).Value != False {
				b.Fatal("wrong verdict")
			}
		}
	})
}
