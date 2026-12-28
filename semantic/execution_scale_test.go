package semantic

import (
	"math/rand/v2"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"slices"
	"strconv"
	"testing"
	"time"

	kf "github.com/ChronoBrew/KairosFlux"
)

func TestBuildExecutionFixture(t *testing.T) {
	dir := os.Getenv("KF_EXECUTION_DIR")
	if dir == "" {
		t.Skip("set KF_EXECUTION_DIR")
	}
	n, err := strconv.Atoi(os.Getenv("KF_SCALE_TERMS"))
	if err != nil || n < 1000 {
		t.Fatal("invalid scale")
	}
	data := filepath.Join(dir, "data")
	if err := os.Mkdir(data, 0700); err != nil {
		t.Fatal(err)
	}
	db, err := kf.NewEmbedded(kf.Options{DataDir: data, MemTableMaxInflightBytes: 16 << 20})
	if err != nil {
		t.Fatal(err)
	}
	id, _ := buildAgentSurvey(t, db, n)
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "root"), []byte(id), 0600); err != nil {
		t.Fatal(err)
	}
	t.Logf("terms=%d root=%s", n, id)
}

// Each process reopens the same on-disk tree. Cold waves get independent empty
// semantic pools; the filesystem and the engine may retain their own caches.
func TestExecutionRound(t *testing.T) {
	dir := os.Getenv("KF_EXECUTION_DIR")
	if dir == "" {
		t.Skip("set KF_EXECUTION_DIR")
	}
	n, err := strconv.Atoi(os.Getenv("KF_SCALE_TERMS"))
	if err != nil || n < 1000 {
		t.Fatal("invalid scale")
	}
	id, err := os.ReadFile(filepath.Join(dir, "root"))
	if err != nil {
		t.Fatal(err)
	}
	db, err := kf.Open(kf.Options{DataDir: freshTree(t, dir), MemTableMaxInflightBytes: 16 << 20})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	e := Endpoint{Family: Family{Source: "signals", Template: "*"}, Path: "value"}
	runInvestigations(t, db, string(id), e, n)
}

// Each wave starts with a newly opened Engine, including an empty block
// cache. Opening the engine is measured separately from issuing requests.
func TestExecutionReopen(t *testing.T) {
	dir := os.Getenv("KF_EXECUTION_DIR")
	if dir == "" {
		t.Skip("set KF_EXECUTION_DIR")
	}
	n, err := strconv.Atoi(os.Getenv("KF_SCALE_TERMS"))
	if err != nil || n < 1000 {
		t.Fatal("invalid scale")
	}
	id, err := os.ReadFile(filepath.Join(dir, "root"))
	if err != nil {
		t.Fatal(err)
	}
	round, _ := strconv.Atoi(os.Getenv("KF_EXECUTION_ROUND"))
	e := Endpoint{Family: Family{Source: "signals", Template: "*"}, Path: "value"}
	const agents, width, waves = 32, 32, 8
	for _, shared := range []int{32, 16, 0} {
		rng := rand.New(rand.NewPCG(901, uint64(round)))
		terms := make([]string, width*agents)
		want := make([]int, len(terms))
		lat := make([]time.Duration, waves*agents)
		var open time.Duration
		for wave := range waves {
			for i := range terms {
				k := rng.IntN(n)
				if i%width < shared {
					k = (wave*width + i%width) % n
				}
				terms[i], want[i] = strconv.Itoa(k), 1+k%7
			}
			data := freshTree(t, dir)
			start := time.Now()
			db, err := kf.Open(kf.Options{DataDir: data, MemTableMaxInflightBytes: 16 << 20})
			if err != nil {
				t.Fatal(err)
			}
			open += time.Since(start)
			probe, _ := agentProbe(db, string(id), e, "batch")
			runCohort(t, probe, agents, terms, want, lat[wave*agents:(wave+1)*agents], nil)
			if err := db.Close(); err != nil {
				t.Fatal(err)
			}
		}
		slices.Sort(lat)
		t.Logf("reopen agents=%d shared=%d p50=%d p99=%d mean_open=%d", agents, shared, lat[len(lat)/2], lat[len(lat)*99/100], open/waves)
	}
}

// WAL replay can flush new tables even for a read-only workload. Isolate
// every open so both revisions start with identical SSTables and WAL.
func freshTree(t *testing.T, dir string) string {
	t.Helper()
	src := filepath.Join(dir, "data")
	dest := filepath.Join(t.TempDir(), "data")
	if runtime.GOOS == "darwin" {
		if err := exec.Command("cp", "-cR", src, dest).Run(); err == nil {
			return dest
		}
		dest = filepath.Join(t.TempDir(), "data")
	}
	if err := os.CopyFS(dest, os.DirFS(src)); err != nil {
		t.Fatal(err)
	}
	return dest
}
