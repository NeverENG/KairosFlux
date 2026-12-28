package semantic

import (
	kf "github.com/ChronoBrew/KairosFlux"
	"os"
	"path/filepath"
	"strconv"
	"testing"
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
	db, err := kf.Open(kf.Options{DataDir: filepath.Join(dir, "data"), MemTableMaxInflightBytes: 16 << 20})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	e := Endpoint{Family: Family{Source: "signals", Template: "*"}, Path: "value"}
	runInvestigations(t, db, string(id), e, n)
}
