package kv

import (
	"bytes"
	"flag"
	"os"
	"strings"
	"testing"
)

var update = flag.Bool("update", false, "rewrite testdata/kv_vectors.txt")

const (
	goFile    = "testdata/kv_vectors.txt"
	bloodFile = "testdata/kv_vectors_blood.txt"
)

// The stored corpus is what this package writes today.
func TestVectorFileIsCurrent(t *testing.T) {
	var buf bytes.Buffer
	n, err := Write(&buf)
	if err != nil {
		t.Fatal(err)
	}
	if n < 30 {
		t.Fatalf("only %d vectors", n)
	}
	if *update {
		if err := os.WriteFile(goFile, buf.Bytes(), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	stored, err := os.ReadFile(goFile)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(stored, buf.Bytes()) {
		t.Fatalf("%s is stale: run `go test ./kv -update`", goFile)
	}
	if _, err := Check(string(stored)); err != nil {
		t.Fatal(err)
	}
}

// What the Blood code wrote for the same messages decodes with Go protobuf
// to the same messages, and is the same bytes.
func TestBloodVectors(t *testing.T) {
	blood, err := os.ReadFile(bloodFile)
	if err != nil {
		t.Fatal(err)
	}
	n, err := Check(string(blood))
	if err != nil {
		t.Fatal(err)
	}
	if n != len(Vectors) {
		t.Fatalf("%d lines", n)
	}
	ours, err := os.ReadFile(goFile)
	if err != nil {
		t.Fatal(err)
	}
	strip := func(s string) string {
		var out []string
		for _, l := range strings.Split(s, "\n") {
			if !strings.HasPrefix(l, "#") {
				out = append(out, l)
			}
		}
		return strings.Join(out, "\n")
	}
	if strip(string(blood)) != strip(string(ours)) {
		t.Fatal("Blood and Go encode the same messages to different bytes")
	}
}

// The reader can fail: a changed byte, a changed type and a missing line are
// refused.
func TestCheckRefusesDamage(t *testing.T) {
	var buf bytes.Buffer
	if _, err := Write(&buf); err != nil {
		t.Fatal(err)
	}
	lines := strings.Split(strings.TrimRight(buf.String(), "\n"), "\n")
	damage := map[string]func([]string) []string{
		"a changed byte": func(ls []string) []string {
			l := ls[4]
			last := "0"
			if l[len(l)-1] == '0' {
				last = "1"
			}
			ls[4] = l[:len(l)-1] + last
			return ls
		},
		"another type": func(ls []string) []string {
			ls[9] = strings.Replace(ls[9], "CloseSessionRequest", "MemberRemoveRequest", 1)
			return ls
		},
		"a missing line": func(ls []string) []string { return append(ls[:6:6], ls[7:]...) },
		"a field the proto does not have": func(ls []string) []string {
			ls[9] += "f80101"
			return ls
		},
	}
	for name, hurt := range damage {
		ls := hurt(append([]string(nil), lines...))
		if _, err := Check(strings.Join(ls, "\n") + "\n"); err == nil {
			t.Errorf("%s: not noticed", name)
		}
	}
}
