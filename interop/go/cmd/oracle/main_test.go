package main

import (
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
)

// protobuf-go varies the whitespace of its text format from binary to binary
// (see oracle.UnstableOutput), so "the same output on every run" has to hold
// across builds, not only inside one process. Build the command until there
// is a binary of each variant, let both write the same seeds, and compare.
func TestOutputDoesNotDependOnTheBinary(t *testing.T) {
	if testing.Short() {
		t.Skip("builds the command several times")
	}
	goTool, err := exec.LookPath("go")
	if err != nil {
		t.Skip("no go tool to build with")
	}
	seeds := 300
	if v, err := strconv.Atoi(os.Getenv("ORACLE_SEEDS")); err == nil && v > 0 {
		seeds = v
	}
	dir := t.TempDir()
	run := func(name string, args ...string) string {
		t.Helper()
		out, err := exec.Command(name, args...).CombinedOutput()
		if err != nil {
			t.Fatalf("%s %s: %v\n%s", name, strings.Join(args, " "), err, out)
		}
		return strings.TrimSpace(string(out))
	}

	corpus := map[string]string{} // variant -> directory
	for i := 0; i < 16 && len(corpus) < 2; i++ {
		// The variant is picked by a hash of the executable's size and a few
		// samples of it; a salt of a new length changes the size.
		bin := filepath.Join(dir, fmt.Sprintf("oracle-%d", i))
		run(goTool, "build", "-ldflags", "-X main.salt="+strings.Repeat("s", 1+i*4099), "-o", bin, ".")
		variant := run(bin, "-text-format")
		if _, ok := corpus[variant]; ok {
			continue
		}
		corpus[variant] = filepath.Join(dir, variant)
		run(bin, "-seed", "0", "-n", strconv.Itoa(seeds), "-out", corpus[variant])
	}
	if len(corpus) < 2 {
		t.Fatalf("16 builds all use the same text format variant: %v", corpus)
	}

	plain, err := os.ReadDir(corpus["plain"])
	if err != nil {
		t.Fatal(err)
	}
	padded, err := os.ReadDir(corpus["padded"])
	if err != nil {
		t.Fatal(err)
	}
	if len(plain) != len(padded) || len(plain) < seeds/2 {
		t.Fatalf("%d files from one binary, %d from the other, for %d seeds", len(plain), len(padded), seeds)
	}
	for _, e := range plain {
		a, err := os.ReadFile(filepath.Join(corpus["plain"], e.Name()))
		if err != nil {
			t.Fatal(err)
		}
		b, err := os.ReadFile(filepath.Join(corpus["padded"], e.Name()))
		if err != nil {
			t.Fatal(err)
		}
		if string(a) != string(b) {
			t.Errorf("%s differs between the two binaries", e.Name())
		}
	}
	if !t.Failed() {
		t.Logf("%d files for seeds 0..%d are identical from a plain and a padded binary", len(plain), seeds-1)
	}
}
