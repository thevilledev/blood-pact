// Command transportvectors writes the transport wire-vector corpus to stdout.
//
//	go run ./cmd/transportvectors > ../../testdata/vectors/transport_go.txt
package main

import (
	"bufio"
	"fmt"
	"os"

	"github.com/thevilledev/blood-pact/interop/go/transport"
)

func main() {
	w := bufio.NewWriter(os.Stdout)
	if _, err := transport.Write(w); err != nil {
		fmt.Fprintln(os.Stderr, "transportvectors:", err)
		os.Exit(1)
	}
	if err := w.Flush(); err != nil {
		fmt.Fprintln(os.Stderr, "transportvectors:", err)
		os.Exit(1)
	}
}
