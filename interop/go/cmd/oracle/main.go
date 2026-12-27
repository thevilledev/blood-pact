// Command oracle writes randomly generated interaction scripts together with
// the output etcd-io/raft v3.7.0 gives for them.
//
//	go run ./cmd/oracle -seed 0 -n 200 -fill -out ../../testdata/oracle
//	go run ./cmd/oracle -seed 0 -n 200 -fill -check ../../testdata/oracle
//	go run ./cmd/oracle -check ../../testdata/oracle
//	go run ./cmd/oracle -seed 0 -n 3000 -stats
//
// With -out, one file oracle_<seed>.txt is written per seed in
// [seed, seed+n). Seeds whose script panics, aborts or does not terminate
// have no output to record and are skipped; with -fill the range is extended
// until n files are written.
//
// With -check, nothing is written. The files are generated again and compared
// with the ones in the directory: the files -seed/-n/-fill select if -n is
// given, otherwise whichever oracle_<seed>.txt files the directory holds. Any
// difference is listed and the exit status is 1.
//
// With -stats, the seeds are generated and a coverage report is printed.
//
// -text-format prints "padded" or "plain", the whitespace variant protobuf-go
// uses for its text format in this very binary, and exits. The files do not
// depend on it; the tests use it to prove that.
package main

import (
	"flag"
	"fmt"
	"os"
	"sort"

	"github.com/thevilledev/blood-pact/interop/go/oracle"
)

// salt is set with -ldflags=-X by the tests to obtain binaries that differ.
var salt string

func main() {
	// A flag set of its own: importing rafttest pulls in datadriven, which
	// registers test flags on the default one.
	fs := flag.NewFlagSet("oracle", flag.ExitOnError)
	var (
		seed  = fs.Uint64("seed", 0, "first seed")
		n     = fs.Int("n", 0, "number of seeds")
		fill  = fs.Bool("fill", false, "keep going past seed+n-1 until n files exist")
		out   = fs.String("out", "", "directory to write oracle_<seed>.txt files to")
		check = fs.String("check", "", "directory to compare freshly generated files with")
		stats = fs.Bool("stats", false, "print a coverage report for the seeds")
		min   = fs.Int("min-commands", 0, "fewest directives in a script (default 10)")
		max   = fs.Int("max-commands", 0, "most directives in a script (default 150)")
		size  = fs.Int("max-bytes", 0, "file size at which a script stops growing; negative for no limit (default 65536)")
		text  = fs.Bool("text-format", false, "print the protobuf text format variant of this binary and exit")
	)
	fs.Parse(os.Args[1:])
	if *text {
		if oracle.TextFormatPadded() {
			fmt.Println("padded")
		} else {
			fmt.Println("plain")
		}
		return
	}
	opts := oracle.Options{MinCommands: *min, MaxCommands: *max, MaxBytes: *size}
	modes := 0
	for _, on := range []bool{*out != "", *check != "", *stats} {
		if on {
			modes++
		}
	}
	if modes != 1 || fs.NArg() != 0 || *n < 0 {
		fmt.Fprintln(os.Stderr, "usage: oracle -seed S -n N [-fill] -out DIR | [-seed S -n N [-fill]] -check DIR | -seed S -n N -stats")
		os.Exit(2)
	}

	switch {
	case *stats:
		oracle.Collect(*seed, *n, opts).Write(os.Stdout)

	case *out != "":
		kept, skipped := oracle.Corpus(*seed, *n, *fill, opts)
		if err := oracle.WriteCorpus(*out, kept); err != nil {
			fail(err)
		}
		fmt.Printf("wrote %d files to %s\n", len(kept), *out)
		report(skipped)

	default:
		var kept, skipped []oracle.Result
		if *n > 0 {
			kept, skipped = oracle.Corpus(*seed, *n, *fill, opts)
		} else {
			seeds, err := oracle.SeedsIn(*check)
			if err != nil {
				fail(err)
			}
			for _, s := range seeds {
				r := oracle.Produce(s, opts)
				kept = append(kept, r)
				if r.Err != nil {
					// There is a file for this seed, yet it no longer runs.
					skipped = append(skipped, r)
				}
			}
		}
		diffs, err := oracle.CheckCorpus(*check, kept)
		if err != nil {
			fail(err)
		}
		for _, d := range diffs {
			fmt.Println(d)
		}
		report(skipped)
		if len(diffs) > 0 {
			fmt.Printf("%s: %d of %d files differ\n", *check, len(diffs), len(kept))
			os.Exit(1)
		}
		fmt.Printf("%s: %d files are current\n", *check, len(kept))
	}
}

// report prints the skipped seeds grouped by reason.
func report(skipped []oracle.Result) {
	if len(skipped) == 0 {
		fmt.Println("skipped 0 seeds")
		return
	}
	groups := map[string][]uint64{}
	for _, r := range skipped {
		reason := oracle.Reason(r.Err)
		groups[reason] = append(groups[reason], r.Seed)
	}
	reasons := make([]string, 0, len(groups))
	for r := range groups {
		reasons = append(reasons, r)
	}
	sort.Slice(reasons, func(i, j int) bool {
		if a, b := len(groups[reasons[i]]), len(groups[reasons[j]]); a != b {
			return a > b
		}
		return reasons[i] < reasons[j]
	})
	fmt.Printf("skipped %d seeds:\n", len(skipped))
	for _, r := range reasons {
		fmt.Printf("  %4d  %s  (seeds %v)\n", len(groups[r]), r, groups[r])
	}
}

func fail(err error) {
	fmt.Fprintln(os.Stderr, "oracle:", err)
	os.Exit(1)
}
