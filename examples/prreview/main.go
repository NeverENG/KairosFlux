// Command prreview evaluates repository-specific evidence outside the kernel.
// Input is the immutable main revision and PR heads from the GitHub reader.
package main

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"regexp"
	"slices"
	"strings"
	"time"

	kf "github.com/ChronoBrew/KairosFlux"
	"github.com/ChronoBrew/KairosFlux/dependency"
	"github.com/ChronoBrew/KairosFlux/evidence"
)

type change struct {
	Head  string
	Paths []string
}
type input struct {
	Base    string
	Changes []change
}
type decision struct {
	Title, Reason, Detail string
	Quiet                 bool
}
type object struct {
	OID, Text   string
	IsTruncated bool
	Entries     []struct{ Name string }
}

var goAction = regexp.MustCompile(`(?m)^[ \t]*-?[ \t]*uses:[ \t]*actions/setup-go@(v[0-9]+)[ \t]*$`)
var sha = regexp.MustCompile("^[a-f0-9]{40}$")

const workflows = ".github/workflows"
const transport = "kairnet/transport/connection.go"

var raftFiles = []string{"raft/raft_election.go", "raft/raft_persist.go", "raft/raft_replication.go", "service/node.go", "service/fsm.go"}

// Query only immutable Git objects. Null blobs are never considered proof of
// deletion; the workflow directory must positively enumerate its entries.
func read(ctx context.Context, in input) (map[string]object, error) {
	keys := []string{in.Base + ":" + workflows, in.Base + ":" + transport}
	for _, p := range raftFiles {
		keys = append(keys, in.Base+":"+p)
	}
	valid := regexp.MustCompile("^[A-Za-z0-9_./-]{1,180}$")
	for _, c := range in.Changes {
		if !sha.MatchString(c.Head) || len(c.Paths) == 0 || len(c.Paths) > 4 {
			return nil, fmt.Errorf("invalid head or scope")
		}
		for _, p := range c.Paths {
			if !valid.MatchString(p) {
				return nil, fmt.Errorf("unsupported path")
			}
			keys = append(keys, c.Head+":"+p, in.Base+":"+p)
		}
	}
	slices.Sort(keys)
	keys = slices.Compact(keys)
	if len(keys) > 80 || !sha.MatchString(in.Base) {
		return nil, fmt.Errorf("unsupported snapshot")
	}
	var q strings.Builder
	q.WriteString(`query{repository(owner:"NeverENG",name:"KairosFlux"){`)
	for i, k := range keys {
		fmt.Fprintf(&q, `f%d:object(expression:%q){oid ...on Blob{text isTruncated} ...on Tree{entries{name}}} `, i, k)
	}
	q.WriteString("}}")
	raw, err := exec.CommandContext(ctx, "gh", "api", "--hostname", "github.com", "graphql", "-f", "query="+q.String()).Output()
	if err != nil {
		return nil, err
	}
	var out struct {
		Data   struct{ Repository map[string]*object }
		Errors []json.RawMessage
	}
	if err = json.Unmarshal(raw, &out); err != nil {
		return nil, err
	}
	if len(out.Errors) > 0 || len(out.Data.Repository) != len(keys) {
		return nil, fmt.Errorf("partial Git response")
	}
	blobs := map[string]object{}
	for i, k := range keys {
		if b := out.Data.Repository[fmt.Sprintf("f%d", i)]; b != nil && !b.IsTruncated && sha.MatchString(b.OID) {
			blobs[k] = *b
		}
	}
	return blobs, nil
}

func judge(c change, get func(string, string) object) decision {
	base := func(p string) object { return get("main", p) }
	same := len(c.Paths) > 0
	for _, p := range c.Paths {
		b := get(c.Head, p)
		if b.OID == "" || b.OID != base(p).OID {
			same = false
		}
	}
	if same {
		return decision{"主分支已有相同文件", "全部改动文件的 Git 对象一致。", "仅比较文件内容，未合并或关闭 PR。", true}
	}
	// Audited changes with path moves. Require the exact reviewed input and
	// replacement blobs. A new edit must be reviewed again.
	if len(c.Paths) == 1 && c.Paths[0] == "network/banNet/connection.go" && get(c.Head, c.Paths[0]).OID == "f362fe4c645f6a212f1fe09283e9d776601fe1cb" && base(transport).OID == "05b6b52ec6d94fbc18a238ed5ca0608eba6156b5" {
		return decision{"连接关闭时的发送保护已有替代实现", "两条发送队列都已使用可取消的写入。", "kairnet/transport/connection.go 的 send 检查关闭状态并监听生命周期结束。覆盖核心行为，未逐行合入。", true}
	}
	if len(c.Paths) == 3 && slices.Contains(c.Paths, "Raft/raft.go") && slices.Contains(c.Paths, "Server/server.go") && slices.Contains(c.Paths, "service/fsm.go") {
		proposal := get(c.Head, "Raft/raft.go").Text
		if !strings.Contains(proposal, "if peerCount == 0 {") || !strings.Contains(proposal, "r.wal.SaveState(") || !strings.Contains(proposal, "r.wal.AppendLog(entry)") || !strings.Contains(get(c.Head, "service/fsm.go").Text, "value == nil && err == nil") || !strings.Contains(get(c.Head, "Server/server.go").Text, "server.SetConnStartFunc(") {
			return decision{}
		}
		for i, token := range []string{"if peerCount == 0 {", "r.wal.SaveState(", "r.wal.AppendLog(entry)", "server.SetConnStartFunc(", "k.getViaCurrentPointer(key)"} {
			if !strings.Contains(base(raftFiles[i]).Text, token) {
				return decision{}
			}
		}
		return decision{"保留主分支的读取逻辑，关闭旧 Raft 提案？", "增量持久化和单节点选举已有实现。旧补丁没有版本回退读取。", "建议保留 main。当前 service/fsm.go 在直接读取未命中时还会查询版本指针，旧补丁直接返回未找到。", false}
	}
	if len(c.Paths) != 1 || !strings.HasPrefix(c.Paths[0], workflows+"/") {
		return decision{}
	}
	p := c.Paths[0]
	a, b := get(c.Head, p), base(p)
	tree := base(workflows)
	absent := len(tree.Entries) > 0 && b.OID == ""
	for _, e := range tree.Entries {
		if workflows+"/"+e.Name == p {
			absent = false
		}
	}
	if absent {
		switch a.OID {
		case "7a914307b8e9f0ef4753f15eec8c1557e53084a4":
			return decision{"BanGD 工作流已移除", "相同配置曾通过 #46 进入主分支。", "6383323 的配置与提案相同。bcb8174 随后移除了工作流，无需为旧配置解决冲突。", true}
		case "fae40532c3f8c456fd8008f3a6ecd28ac1c77b62":
			return decision{"CodeQL 升级已失去目标", "security.yml 已删除，旧升级无法直接应用。", "7d434ba 删除了原工作流。这不代表 CodeQL 已升级，恢复扫描需要另行决定。", true}
		}
	}
	proposed, current := goAction.FindAllStringSubmatch(a.Text, -1), goAction.FindAllStringSubmatch(b.Text, -1)
	if len(proposed) > 0 && len(current) == 1 {
		version := proposed[0][1]
		for _, m := range proposed {
			if m[1] != version {
				return decision{}
			}
		}
		if version != current[0][1] {
			return decision{"把 CI 的 setup-go 更新到 " + version + "？", fmt.Sprintf("主分支仍用 %s。提案有 %d 处引用，当前工作流只有 1 处。", current[0][1], len(proposed)), "建议基于 main 单独更新 " + strings.TrimPrefix(p, workflows+"/") + " 并重新跑 CI。旧检查结果无法说明新工作流是否通过。", false}
		}
	}
	return decision{}
}

func evaluate(ctx context.Context, in input, blobs map[string]object) (map[string]decision, error) {
	dir, err := os.MkdirTemp("", "kairos-review-")
	if err != nil {
		return nil, err
	}
	defer os.RemoveAll(dir)
	db, err := kf.NewEmbedded(kf.Options{DataDir: dir})
	if err != nil {
		return nil, err
	}
	defer db.Close()
	var sources []evidence.Source
	var rules []dependency.Rule
	seen := map[string]bool{}
	for _, c := range append([]change{{Head: in.Base}}, in.Changes...) {
		name := c.Head
		if seen[name] {
			continue
		}
		seen[name] = true
		if name == in.Base {
			name = "main"
		} else {
			rules = append(rules, dependency.Rule{ID: name, Revision: "review/v1", Eval: func(_ context.Context, v *dependency.View) (dependency.Fields, error) {
				d := judge(c, func(source, path string) object {
					var b object
					if data, ok := v.Payload(source, source+"/"+path); ok {
						_ = json.Unmarshal(data, &b)
					}
					return b
				})
				raw, err := json.Marshal(d)
				return dependency.Fields{"decision": raw}, err
			}})
		}
		src := evidence.Source{Reader: db, Cut: evidence.Cut{Name: name, Position: c.Head}}
		for key, b := range blobs {
			path, ok := strings.CutPrefix(key, c.Head+":")
			if !ok {
				continue
			}
			raw, err := json.Marshal(b)
			if err != nil {
				return nil, err
			}
			k := name + "/" + path
			seq, err := db.PutVersioned(k, raw, 1, name, 1)
			if err != nil {
				return nil, err
			}
			src.Refs = append(src.Refs, evidence.Pin(k, seq, raw))
		}
		sources = append(sources, src)
	}
	snap, err := evidence.Capture(ctx, db, evidence.Scope{Name: "NeverENG/KairosFlux", Until: 2}, sources...)
	if err != nil {
		return nil, err
	}
	g, err := dependency.Build(ctx, dependency.Input{Snapshot: snap}, rules...)
	if err != nil {
		return nil, err
	}
	out := map[string]decision{}
	for _, r := range rules {
		raw, _ := g.Get(r.ID, "decision")
		var d decision
		if err = json.Unmarshal(raw, &d); err != nil {
			return nil, err
		}
		if d.Title != "" {
			out[r.ID] = d
		}
	}
	return out, nil
}

func run() error {
	var in input
	if err := json.NewDecoder(os.Stdin).Decode(&in); err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(context.Background(), 35*time.Second)
	defer cancel()
	blobs, err := read(ctx, in)
	if err != nil {
		return err
	}
	out, err := evaluate(ctx, in, blobs)
	if err != nil {
		return err
	}
	return json.NewEncoder(os.Stdout).Encode(out)
}
func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
