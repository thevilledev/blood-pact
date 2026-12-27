package oracle

import (
	"flag"
	"os"
	"path/filepath"
	"testing"

	"github.com/cockroachdb/datadriven"
	"go.etcd.io/raft/v3/rafttest"
)

// replay runs the file at path the way etcd's interaction_test.go runs its
// testdata: a fresh env, datadriven.RunTest, env.Handle for every directive.
// datadriven fails t on the first output that differs from the file.
func replay(t *testing.T, path string) {
	t.Helper()
	env := rafttest.NewInteractionEnv(&rafttest.InteractionOpts{
		SetRandomizedElectionTimeout: setRandomizedElectionTimeout,
	})
	datadriven.RunTest(t, path, func(t *testing.T, d *datadriven.TestData) string {
		return env.Handle(t, *d)
	})
}

// What Run returns must be a file datadriven accepts as it is: every output
// where datadriven looks for it, equal to what the env answers.
func TestDatadrivenAcceptsRunOutput(t *testing.T) {
	seeds := envInt("ORACLE_DATADRIVEN_SEEDS", 60)
	if testing.Short() {
		seeds = 15
	}
	dir := t.TempDir()
	kept := 0
	for _, r := range ProduceRange(0, seeds, Options{}) {
		if r.Err != nil {
			continue
		}
		kept++
		path := filepath.Join(dir, FileName(r.Seed))
		if err := os.WriteFile(path, []byte(r.File), 0o644); err != nil {
			t.Fatal(err)
		}
		replay(t, path)
	}
	if kept < seeds/2 {
		t.Fatalf("only %d of %d seeds produced a file", kept, seeds)
	}
}

// The same for every file of the committed corpus.
func TestDatadrivenAcceptsCorpus(t *testing.T) {
	paths, err := filepath.Glob(filepath.Join(corpusDir, "oracle_*.txt"))
	if err != nil {
		t.Fatal(err)
	}
	if len(paths) != corpusSize {
		t.Fatalf("%s holds %d files, want %d", corpusDir, len(paths), corpusSize)
	}
	for _, p := range paths {
		replay(t, p)
	}
}

// Run must write the very bytes `go test -rewrite` writes. Let datadriven
// rewrite the bare script and compare.
func TestRunMatchesDatadrivenRewrite(t *testing.T) {
	rewriteFlag := flag.Lookup("rewrite")
	if rewriteFlag == nil {
		t.Fatal("datadriven did not register its -rewrite flag")
	}
	old := rewriteFlag.Value.String()
	if err := flag.Set("rewrite", "true"); err != nil {
		t.Fatal(err)
	}
	defer flag.Set("rewrite", old)

	seeds := 40
	if testing.Short() {
		seeds = 10
	}
	dir := t.TempDir()
	for _, r := range ProduceRange(1000, seeds, Options{}) {
		if r.Err != nil {
			continue
		}
		path := filepath.Join(dir, FileName(r.Seed))
		if err := os.WriteFile(path, []byte(r.Script), 0o644); err != nil {
			t.Fatal(err)
		}
		replay(t, path)
		got, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		if string(got) != r.File {
			t.Fatalf("seed %d: datadriven -rewrite and Run disagree (first difference at line %d)",
				r.Seed, firstDiffLine(string(got), r.File))
		}
	}
}
