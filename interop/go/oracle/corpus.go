package oracle

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"runtime"
	"sort"
	"strconv"
	"strings"
	"sync"
)

// Result is what one seed produces.
type Result struct {
	Seed uint64
	// Script is what Generate returned.
	Script string
	// File is the script with outputs, or empty if Err is set.
	File string
	// Err is why the seed is discarded: the script panicked, aborted, did
	// not terminate, or printed something that is not reproducible.
	Err error
}

// Produce generates the script for seed and runs it.
func Produce(seed uint64, opts Options) Result {
	r := Result{Seed: seed, Script: Generate(seed, opts)}
	r.File, r.Err = Run(r.Script)
	return r
}

// ProduceRange produces seeds start..start+n-1, in order.
func ProduceRange(start uint64, n int, opts Options) []Result {
	out := make([]Result, n)
	parallel(n, func(i int) { out[i] = Produce(start+uint64(i), opts) })
	return out
}

// parallel calls f(0..n-1) on all CPUs. Each call works on its own env, so
// the order of execution does not matter.
func parallel(n int, f func(i int)) {
	var wg sync.WaitGroup
	next := make(chan int)
	for w := 0; w < min(runtime.GOMAXPROCS(0), max(n, 1)); w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := range next {
				f(i)
			}
		}()
	}
	for i := 0; i < n; i++ {
		next <- i
	}
	close(next)
	wg.Wait()
}

// Corpus produces a corpus starting at seed start. Without fill it covers the
// seeds start..start+n-1 and returns the ones that ran; with fill it carries
// on past start+n-1 until n seeds have run. Discarded seeds are returned in
// skipped.
func Corpus(start uint64, n int, fill bool, opts Options) (kept, skipped []Result) {
	next := start
	want := n
	for want > 0 {
		for _, r := range ProduceRange(next, want, opts) {
			if r.Err != nil {
				skipped = append(skipped, r)
			} else {
				kept = append(kept, r)
			}
		}
		next += uint64(want)
		if !fill {
			break
		}
		want = n - len(kept)
	}
	return kept, skipped
}

// FileName is the name of the corpus file for seed.
func FileName(seed uint64) string { return fmt.Sprintf("oracle_%d.txt", seed) }

var fileNameRe = regexp.MustCompile(`^oracle_([0-9]+)\.txt$`)

// SeedOf is the inverse of FileName.
func SeedOf(name string) (uint64, bool) {
	m := fileNameRe.FindStringSubmatch(name)
	if m == nil {
		return 0, false
	}
	seed, err := strconv.ParseUint(m[1], 10, 64)
	return seed, err == nil
}

// WriteCorpus writes the kept results to dir as oracle_<seed>.txt.
func WriteCorpus(dir string, kept []Result) error {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return err
	}
	for _, r := range kept {
		if err := os.WriteFile(filepath.Join(dir, FileName(r.Seed)), []byte(r.File), 0o644); err != nil {
			return err
		}
	}
	return nil
}

// CheckCorpus compares dir with want and returns one line per difference: a
// file that is missing, a file whose content differs, a file that should not
// be there. Files not named oracle_<seed>.txt are ignored.
func CheckCorpus(dir string, want []Result) ([]string, error) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return nil, err
	}
	have := map[string]bool{}
	for _, e := range entries {
		if _, ok := SeedOf(e.Name()); ok {
			have[e.Name()] = true
		}
	}
	var diffs []string
	for _, r := range want {
		name := FileName(r.Seed)
		if !have[name] {
			diffs = append(diffs, name+": missing")
			continue
		}
		delete(have, name)
		got, err := os.ReadFile(filepath.Join(dir, name))
		if err != nil {
			return nil, err
		}
		if string(got) != r.File {
			diffs = append(diffs, fmt.Sprintf("%s: differs (first difference at line %d)", name, firstDiffLine(string(got), r.File)))
		}
	}
	var extra []string
	for name := range have {
		extra = append(extra, name)
	}
	sort.Strings(extra)
	for _, name := range extra {
		diffs = append(diffs, name+": not expected here")
	}
	return diffs, nil
}

// SeedsIn lists the seeds of the corpus files in dir, ascending.
func SeedsIn(dir string) ([]uint64, error) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return nil, err
	}
	var seeds []uint64
	for _, e := range entries {
		if seed, ok := SeedOf(e.Name()); ok {
			seeds = append(seeds, seed)
		}
	}
	sort.Slice(seeds, func(i, j int) bool { return seeds[i] < seeds[j] })
	return seeds, nil
}

func firstDiffLine(a, b string) int {
	la, lb := strings.Split(a, "\n"), strings.Split(b, "\n")
	for i := 0; i < len(la) && i < len(lb); i++ {
		if la[i] != lb[i] {
			return i + 1
		}
	}
	return min(len(la), len(lb)) + 1
}

var (
	digitsRe = regexp.MustCompile(`[0-9]+`)
	// A panic inside a goroutine-started handler can carry addresses.
	hexRe = regexp.MustCompile(`0x[0-9a-f]+`)
)

// Reason reduces the error of a discarded seed to a message that is the same
// for every seed that failed the same way: the command name and the panic
// text with all numbers replaced by N.
func Reason(err error) string {
	norm := func(s string) string {
		return digitsRe.ReplaceAllString(hexRe.ReplaceAllString(s, "N"), "N")
	}
	cmd := func(directive string) string {
		name, _, _ := strings.Cut(directive, " ")
		return name
	}
	var (
		pe *PanicError
		fe *FatalError
		te *TimeoutError
		ue *UnstableError
	)
	switch {
	case errors.As(err, &pe):
		return fmt.Sprintf("panic in %s: %s", cmd(pe.Directive), norm(pe.Value))
	case errors.As(err, &fe):
		return fmt.Sprintf("t.Fatal in %s", cmd(fe.Directive))
	case errors.As(err, &te):
		return fmt.Sprintf("%s did not terminate", cmd(te.Directive))
	case errors.As(err, &ue):
		return fmt.Sprintf("%s printed protobuf text format (unstable across builds)", cmd(ue.Directive))
	default:
		return norm(err.Error())
	}
}
