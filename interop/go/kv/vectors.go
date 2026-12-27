// Package kv checks the wire format of the key-value server's client API
// (proto/pact/v1/kv.proto) against Go protobuf.
//
// The messages are built here from the .proto file itself: it is compiled
// when the test runs (github.com/bufbuild/protocompile) and the messages are
// filled in from JSON (protojson) and encoded by google.golang.org/protobuf.
// No generated Go code is involved, so nothing can be stale.
//
// testdata/kv_vectors.txt holds one line per message: its type, a label, and
// its bytes in hex ("-" when the encoding is empty). The Blood test
// `pkg/pact/kv/vectors_tests.blood` builds the same messages from the Blood
// code generated from the same file, and requires the same bytes; it also
// decodes every line and encodes it again.
package kv

import (
	"context"
	"encoding/hex"
	"fmt"
	"io"
	"path/filepath"
	"runtime"
	"strings"

	"github.com/bufbuild/protocompile"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/types/dynamicpb"
)

// Vector is one message of the corpus.
type Vector struct {
	// Type is the message's name in package pact.v1.
	Type string
	// Label tells two vectors of one type apart.
	Label string
	// JSON is the message in protobuf's JSON form.
	JSON string
}

const header = `{"clusterId":"7","memberId":"2","raftTerm":"5","revision":"1234"}`

// "k1", "v1", "k2" and the bytes 00 ff 10 in base64.
const (
	k1  = "azE="
	v1  = "djE="
	k2  = "azI="
	raw = "AP8Q"
)

// Vectors is the corpus. The Blood test holds the same list.
var Vectors = []Vector{
	{"ResponseHeader", "plain", header},
	{"ResponseHeader", "largest", `{"clusterId":"18446744073709551615","memberId":"18446744073709551615","raftTerm":"18446744073709551615","revision":"18446744073709551615"}`},
	{"Error", "not-leader", `{"code":"ERROR_NOT_LEADER","message":"not the leader","leaderId":"3","leaderAddress":"127.0.0.1:2379"}`},
	{"Error", "not-ready", `{"code":"ERROR_NOT_READY","message":"learner 4 has 0 of 9 entries"}`},
	{"KeyValue", "plain", `{"key":"` + k1 + `","value":"` + v1 + `","version":"3","createRevision":"10","modRevision":"12"}`},
	{"OpenSessionRequest", "empty", `{}`},
	{"OpenSessionResponse", "opened", `{"header":` + header + `,"sessionId":"41"}`},
	{"CloseSessionRequest", "plain", `{"sessionId":"41"}`},
	{"GetRequest", "serializable", `{"key":"` + k1 + `","serializable":true}`},
	{"GetResponse", "found", `{"header":` + header + `,"found":true,"kv":{"key":"` + k1 + `","value":"` + raw + `","version":"3","createRevision":"10","modRevision":"12"}}`},
	{"GetResponse", "timed-out", `{"header":` + header + `,"error":{"code":"ERROR_TIMED_OUT","message":"no answer in time"}}`},
	{"PutRequest", "in-session", `{"sessionId":"41","sequence":"2","key":"` + k1 + `","value":"` + raw + `"}`},
	{"PutRequest", "no-session", `{"key":"` + k2 + `","value":"` + v1 + `"}`},
	{"PutResponse", "done", `{"header":` + header + `,"version":"4"}`},
	{"DeleteRequest", "plain", `{"sessionId":"41","sequence":"3","key":"` + k1 + `"}`},
	{"DeleteResponse", "deleted", `{"header":` + header + `,"deleted":true}`},
	{"CompareAndSwapRequest", "version", `{"sessionId":"41","sequence":"4","key":"` + k1 + `","expectVersion":"4","value":"` + v1 + `"}`},
	{"CompareAndSwapRequest", "value", `{"sessionId":"41","sequence":"5","key":"` + k1 + `","compare":"COMPARE_VALUE","expectValue":"` + raw + `","value":"` + v1 + `"}`},
	{"CompareAndSwapRequest", "mod-revision-delete", `{"sessionId":"41","sequence":"6","key":"` + k1 + `","compare":"COMPARE_MOD_REVISION","expectModRevision":"12","delete":true}`},
	{"CompareAndSwapResponse", "succeeded", `{"header":` + header + `,"succeeded":true,"version":"5","modRevision":"20"}`},
	{"RangeRequest", "all-fields", `{"start":"` + k1 + `","end":"` + k2 + `","prefix":"` + raw + `","limit":100,"serializable":true,"keysOnly":true}`},
	{"RangeResponse", "two", `{"header":` + header + `,"kvs":[{"key":"` + k1 + `","value":"` + v1 + `","version":"1","createRevision":"8","modRevision":"8"},{"key":"` + k2 + `","version":"2","createRevision":"9","modRevision":"11"}],"more":true,"next":"` + k2 + `"}`},
	{"StatusRequest", "digest", `{"digest":true}`},
	{"StatusResponse", "leader", `{"header":` + header + `,"version":"0.1.0","role":"leader","leaderId":"2","term":"5","commitIndex":"1234","appliedIndex":"1233","snapshotIndex":"1000","firstIndex":"501","lastIndex":"1240","boots":"3","keys":"17","storeBytes":"4096","sessions":"5","pending":"1","voters":["1","2","3"],"learners":["4"],"progress":[{"id":"1","matched":"1240","active":true},{"id":"4","matched":"7","learner":true}],"storeWrites":"900","snapshots":"2","installs":"1","ticksSkipped":"6","connections":"9","stateDigest":"18446744073709551615"}`},
	{"StatusResponse", "removed", `{"header":` + header + `,"role":"follower","removed":true}`},
	{"MemberListRequest", "serializable", `{"serializable":true}`},
	{"MemberListResponse", "two", `{"header":` + header + `,"members":[{"id":"1","peerAddress":"10.0.0.1:2380","clientAddress":"10.0.0.1:2379"},{"id":"4","peerAddress":"10.0.0.4:2380","clientAddress":"10.0.0.4:2379","learner":true}]}`},
	{"MemberAddRequest", "plain", `{"id":"4","peerAddress":"10.0.0.4:2380","clientAddress":"10.0.0.4:2379"}`},
	{"MemberPromoteRequest", "plain", `{"id":"4"}`},
	{"MemberRemoveRequest", "plain", `{"id":"3"}`},
	{"TransferLeadershipRequest", "plain", `{"targetId":"2"}`},
	{"SnapshotResponse", "plain", `{"header":` + header + `,"snapshotIndex":"1000"}`},
}

// ProtoDir is the repository's proto directory.
func ProtoDir() string {
	_, file, _, _ := runtime.Caller(0)
	return filepath.Join(filepath.Dir(file), "..", "..", "..", "proto")
}

// Compile reads pact/v1/kv.proto.
func Compile() (protoreflect.FileDescriptor, error) {
	c := protocompile.Compiler{Resolver: &protocompile.SourceResolver{ImportPaths: []string{ProtoDir()}}}
	files, err := c.Compile(context.Background(), "pact/v1/kv.proto")
	if err != nil {
		return nil, err
	}
	return files[0], nil
}

// Build makes the message a vector describes.
func Build(fd protoreflect.FileDescriptor, v Vector) (proto.Message, error) {
	md := fd.Messages().ByName(protoreflect.Name(v.Type))
	if md == nil {
		return nil, fmt.Errorf("kv.proto has no message %s", v.Type)
	}
	m := dynamicpb.NewMessage(md)
	if err := protojson.Unmarshal([]byte(v.JSON), m); err != nil {
		return nil, fmt.Errorf("%s %s: %w", v.Type, v.Label, err)
	}
	return m, nil
}

// Encode is the message's bytes, fields in the order of their numbers.
func Encode(m proto.Message) ([]byte, error) {
	return proto.MarshalOptions{Deterministic: true}.Marshal(m)
}

// Write writes the corpus and answers how many vectors it holds.
func Write(w io.Writer) (int, error) {
	fd, err := Compile()
	if err != nil {
		return 0, err
	}
	fmt.Fprintln(w, "# pact.v1 KV vectors (proto/pact/v1/kv.proto), encoded by Go protobuf. Written by")
	fmt.Fprintln(w, "# `go test ./kv -update`; read by pkg/pact/kv/vectors_tests.blood. Do not edit.")
	for _, v := range Vectors {
		m, err := Build(fd, v)
		if err != nil {
			return 0, err
		}
		b, err := Encode(m)
		if err != nil {
			return 0, err
		}
		h := hex.EncodeToString(b)
		if len(b) == 0 {
			h = "-"
		}
		fmt.Fprintf(w, "%s %s %s\n", v.Type, v.Label, h)
	}
	return len(Vectors), nil
}

// Check reads a corpus: every line must name a vector of the list, in order,
// decode as its type to the message the vector describes, and encode back to
// the same bytes. It answers how many lines it checked.
func Check(text string) (int, error) {
	fd, err := Compile()
	if err != nil {
		return 0, err
	}
	n := 0
	for i, line := range strings.Split(strings.TrimRight(text, "\n"), "\n") {
		if strings.HasPrefix(line, "#") {
			continue
		}
		words := strings.Fields(line)
		if len(words) != 3 {
			return n, fmt.Errorf("line %d: %d words", i+1, len(words))
		}
		if n >= len(Vectors) {
			return n, fmt.Errorf("line %d: more lines than vectors", i+1)
		}
		v := Vectors[n]
		if words[0] != v.Type || words[1] != v.Label {
			return n, fmt.Errorf("line %d: is %s %s, want %s %s", i+1, words[0], words[1], v.Type, v.Label)
		}
		var wire []byte
		if words[2] != "-" {
			if wire, err = hex.DecodeString(words[2]); err != nil {
				return n, fmt.Errorf("line %d: %w", i+1, err)
			}
		}
		want, err := Build(fd, v)
		if err != nil {
			return n, err
		}
		got := dynamicpb.NewMessage(want.ProtoReflect().Descriptor())
		if err := proto.Unmarshal(wire, got); err != nil {
			return n, fmt.Errorf("line %d: %s %s does not decode: %w", i+1, v.Type, v.Label, err)
		}
		if len(got.GetUnknown()) != 0 {
			return n, fmt.Errorf("line %d: %s %s has fields the proto does not", i+1, v.Type, v.Label)
		}
		if !proto.Equal(got, want) {
			return n, fmt.Errorf("line %d: %s %s decodes to %s", i+1, v.Type, v.Label, protojson.Format(got))
		}
		again, err := Encode(got)
		if err != nil {
			return n, err
		}
		if hex.EncodeToString(again) != hex.EncodeToString(wire) {
			return n, fmt.Errorf("line %d: %s %s encodes back to other bytes", i+1, v.Type, v.Label)
		}
		n++
	}
	if n != len(Vectors) {
		return n, fmt.Errorf("%d lines for %d vectors", n, len(Vectors))
	}
	return n, nil
}
