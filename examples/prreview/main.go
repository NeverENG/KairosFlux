// prreview investigates immutable Git revisions. Codex can request literal
// searches, never commands. Only the kernel decides whether to suppress a task.
package main

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"os"
	"os/exec"
	"path"
	"regexp"
	"slices"
	"strings"
	"time"
	"unicode/utf8"
)

type change struct {
	Number            int
	Head, Title, Body string
	ChangedFiles      int
}
type input struct {
	Base    string
	Changes []change
}
type patch struct{ Filename, Patch, Status string }
type proposal struct {
	change
	Files []patch
}
type excerpt struct {
	ID   int
	Path string
	Line int
	Code string
}
type investigation struct {
	plan
	Evidence     []excerpt
	MissingPaths []string
}
type decision struct {
	Title, Reason, Detail, Status string
	Quiet                         bool
}

var sha = regexp.MustCompile("^[0-9a-f]{40}$")

func get(ctx context.Context, path string) ([]byte, error) {
	return exec.CommandContext(ctx, "gh", "api", "--hostname", "github.com", "repos/NeverENG/KairosFlux/"+path).Output()
}

func collect(ctx context.Context, in input) ([]proposal, error) {
	if !sha.MatchString(in.Base) || len(in.Changes) == 0 || len(in.Changes) > 8 {
		return nil, errors.New("invalid scope")
	}
	var out []proposal
	for _, c := range in.Changes {
		if !sha.MatchString(c.Head) || c.Number <= 0 || c.ChangedFiles < 1 || c.ChangedFiles > 24 {
			continue
		}
		raw, err := get(ctx, "compare/"+in.Base+"..."+c.Head)
		var diff struct{ Files []patch }
		if err != nil || json.Unmarshal(raw, &diff) != nil || len(diff.Files) != c.ChangedFiles {
			continue
		}
		size := 0
		for _, f := range diff.Files {
			size += len(f.Patch)
			if f.Patch == "" {
				size += 50000
			}
		}
		if size > 40000 {
			continue
		}
		if len(c.Body) > 1600 {
			c.Body = c.Body[:1600]
		}
		out = append(out, proposal{c, diff.Files})
	}
	if len(out) == 0 {
		return nil, errors.New("no complete patches")
	}
	return out, nil
}

func inventory(ctx context.Context, base string) (map[string]string, error) {
	raw, err := get(ctx, "tarball/"+base)
	if err != nil {
		return nil, err
	}
	zr, err := gzip.NewReader(bytes.NewReader(raw))
	if err != nil {
		return nil, err
	}
	defer zr.Close()
	tr := tar.NewReader(io.LimitReader(zr, 64<<20))
	files := map[string]string{}
	for {
		h, err := tr.Next()
		if err == io.EOF {
			break
		}
		if err != nil {
			return nil, err
		}
		if h.Typeflag == tar.TypeDir {
			continue
		}
		_, path, ok := strings.Cut(h.Name, "/")
		if !ok {
			continue
		}
		files[path] = ""
		if h.Typeflag != tar.TypeReg || h.Size > 512<<10 {
			continue
		}
		b, err := io.ReadAll(tr)
		if err != nil {
			return nil, err
		}
		if utf8.Valid(b) && !bytes.Contains(b, []byte{0}) {
			files[path] = string(b)
		}
	}
	if len(files) == 0 {
		return nil, errors.New("empty tree")
	}
	return files, nil
}

// Search across paths so moves and split files are visible. Bound each term
// separately; a common identifier must not exhaust the evidence budget.
func search(p proposal, goal plan, files map[string]string, challenge bool) investigation {
	result := investigation{plan: goal}
	paths := slices.Sorted(maps.Keys(files))
	terms := goal.Search
	if challenge {
		terms = goal.Challenge
	}
	for _, f := range p.Files {
		if _, ok := files[f.Filename]; !ok {
			result.MissingPaths = append(result.MissingPaths, f.Filename)
		}
	}
	// Always inspect surviving files, moved names and siblings of removed files.
	// A search for a proposed version alone can miss the installed version.
	seen := map[string]bool{}
	add := func(name string, start int, code string) {
		result.Evidence = append(result.Evidence, excerpt{len(result.Evidence) + 1, name, start, code})
	}
	budget := 48000
	for _, f := range p.Files {
		for _, name := range paths {
			if !strings.EqualFold(path.Base(name), path.Base(f.Filename)) {
				continue
			}
			text := files[name]
			if len(text) == 0 || len(text) > budget {
				continue
			}
			budget -= len(text)
			lines := strings.Split(text, "\n")
			for i := 0; i < len(lines); i += 48 {
				add(name, i+1, strings.Join(lines[i:min(i+48, len(lines))], "\n"))
			}
			seen[name] = true
		}
	}
	for _, missing := range result.MissingPaths {
		for _, name := range paths {
			text := files[name]
			if !seen[name] && path.Dir(name) == path.Dir(missing) && len(text) > 0 && len(text) < 4096 && len(text) <= budget {
				add(name, 1, text)
				budget -= len(text)
				seen[name] = true
			}
		}
	}
	size := 0
	for _, term := range terms[:min(8, len(terms))] {
		term = strings.ToLower(strings.TrimSpace(term))
		if len(term) < 3 || len(term) > 128 {
			continue
		}
		hits := 0
		for _, path := range paths {
			if hits >= 4 {
				break
			}
			if seen[path] || !strings.Contains(strings.ToLower(files[path]), term) {
				continue
			}
			lines := strings.Split(files[path], "\n")
			for i, line := range lines {
				if hits >= 4 {
					break
				}
				if !strings.Contains(strings.ToLower(line), term) {
					continue
				}
				start, end := max(0, i-5), min(len(lines), i+9)
				key := fmt.Sprintf("%s:%d", path, i)
				if seen[key] {
					continue
				}
				code := strings.Join(lines[start:end], "\n")
				if len(code) > 1200 || size+len(code) > 17500 {
					continue
				}
				result.Evidence = append(result.Evidence, excerpt{len(result.Evidence) + 1, path, start + 1, code})
				seen[key] = true
				size += len(code)
				hits++
			}
		}
	}
	return result
}
func progress(s string) { fmt.Fprintln(os.Stderr, "phase:", s) }
func run() error {
	var in input
	if err := json.NewDecoder(os.Stdin).Decode(&in); err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(context.Background(), 180*time.Second)
	defer cancel()
	dir, err := os.MkdirTemp("", "kairos-review-")
	if err != nil {
		return err
	}
	defer os.RemoveAll(dir)
	progress("正在读取 PR 差异")
	proposals, err := collect(ctx, in)
	if err != nil {
		return err
	}
	files, err := inventory(ctx, in.Base)
	if err != nil {
		return err
	}
	progress("Codex 正在提取变更意图")
	plans, err := ask[plan](ctx, dir, "plan", intentPrompt, map[string]any{"proposals": proposals, "mainPaths": slices.Sorted(maps.Keys(files))})
	if err != nil {
		return err
	}
	progress("正在检索主分支与测试")

	var first, second []investigation
	for _, p := range proposals {
		goal, ok := plans[p.Number]
		if !ok || goal.Intent == "" {
			continue
		}
		first = append(first, search(p, goal, files, false))

	}
	progress("正在验证实现")
	checks, err := ask[verdict](ctx, dir, "check", verifyPrompt+"对未确认的条件给出最多 5 个可直接搜索主分支的短代码子串 Followup，优先精确函数名、调用点、资格条件。", first)
	if err != nil {
		return err
	}
	progress("正在追查缺口与反例")
	for _, p := range proposals {
		goal, ok := plans[p.Number]
		if !ok || goal.Intent == "" {
			continue
		}
		follow := checks[p.Number].Followup
		goal.Challenge = append(slices.Clone(follow[:min(len(follow), 5)]), goal.Challenge...)
		second = append(second, search(p, goal, files, true))
	}
	attacks, err := ask[verdict](ctx, dir, "challenge", verifyPrompt+"独立尝试推翻已覆盖假设，寻找遗漏行为。只依据展示的主分支证据，不确定则明确指出。", second)
	if err != nil {
		return err
	}
	progress("KairosFlux 正在核对证据")
	return decide(ctx, os.Stdout, dir, in, proposals, files, first, second, checks, attacks)
}
func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
