// Command vectors writes the raftpb wire-vector corpus to stdout.
//
//	go run ./cmd/vectors > ../../testdata/vectors/raftpb.txt
package main

import (
	"bufio"
	"fmt"
	"os"

	"github.com/thevilledev/blood-pact/interop/go/vectors"
)

func main() {
	w := bufio.NewWriter(os.Stdout)
	if _, err := vectors.Write(w); err != nil {
		fmt.Fprintln(os.Stderr, "vectors:", err)
		os.Exit(1)
	}
	if err := w.Flush(); err != nil {
		fmt.Fprintln(os.Stderr, "vectors:", err)
		os.Exit(1)
	}
}
