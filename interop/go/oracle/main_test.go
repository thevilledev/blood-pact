package oracle

import (
	"flag"
	"os"
	"testing"
)

func TestMain(m *testing.M) {
	// With -v, datadriven echoes every directive and its output: megabytes
	// for the corpus. The tests here only care whether it accepts the files.
	if f := flag.Lookup("datadriven-quiet"); f != nil {
		f.Value.Set("true")
	}
	os.Exit(m.Run())
}
