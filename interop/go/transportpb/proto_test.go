package transportpb

import (
	"fmt"
	"os"
	"regexp"
	"sort"
	"strings"
	"testing"

	"google.golang.org/protobuf/reflect/protoreflect"
)

const protoFile = "../../../proto/pact/v1/transport.proto"

var (
	messageRE = regexp.MustCompile(`^message (\w+) \{$`)
	fieldRE   = regexp.MustCompile(`^\s+(\w+) (\w+) = (\d+);$`)
	rpcRE     = regexp.MustCompile(`^\s+rpc (\w+)\((stream )?(\w+)\) returns \((stream )?(\w+)\);$`)
)

// shape lists what a schema declares, one line per field and per call.
func shapeOfProto(t *testing.T) []string {
	raw, err := os.ReadFile(protoFile)
	if err != nil {
		t.Fatal(err)
	}
	var out []string
	message := ""
	for _, line := range strings.Split(string(raw), "\n") {
		if m := messageRE.FindStringSubmatch(line); m != nil {
			message = m[1]
			out = append(out, "message "+message)
		} else if m := fieldRE.FindStringSubmatch(line); m != nil && message != "" {
			out = append(out, fmt.Sprintf("field %s.%s %s = %s", message, m[2], m[1], m[3]))
		} else if m := rpcRE.FindStringSubmatch(line); m != nil {
			out = append(out, fmt.Sprintf("rpc %s(%s%s) returns (%s%s)", m[1], m[2], m[3], m[4], m[5]))
		} else if line == "}" {
			message = ""
		}
	}
	sort.Strings(out)
	return out
}

func shapeOfGo() []string {
	var out []string
	fd := File_pact_v1_transport_proto
	for i := 0; i < fd.Messages().Len(); i++ {
		md := fd.Messages().Get(i)
		out = append(out, "message "+string(md.Name()))
		for j := 0; j < md.Fields().Len(); j++ {
			f := md.Fields().Get(j)
			out = append(out, fmt.Sprintf("field %s.%s %s = %d", md.Name(), f.Name(), f.Kind(), f.Number()))
		}
	}
	stream := func(on bool) string {
		if on {
			return "stream "
		}
		return ""
	}
	for i := 0; i < fd.Services().Len(); i++ {
		sd := fd.Services().Get(i)
		for j := 0; j < sd.Methods().Len(); j++ {
			m := sd.Methods().Get(j)
			out = append(out, fmt.Sprintf("rpc %s(%s%s) returns (%s%s)", m.Name(),
				stream(m.IsStreamingClient()), m.Input().Name(), stream(m.IsStreamingServer()), m.Output().Name()))
		}
	}
	sort.Strings(out)
	return out
}

// transport.pb.go is generated from proto/pact/v1/transport.proto with
// protoc (scripts/gen_proto.sh go), which CI does not have. This notices when
// the schema has changed and the Go code has not: every message, field,
// number, type and call of the one must be in the other.
func TestGeneratedCodeMatchesProto(t *testing.T) {
	want := shapeOfProto(t)
	got := shapeOfGo()
	if len(want) < 25 {
		t.Fatalf("read only %d declarations from %s", len(want), protoFile)
	}
	if strings.Join(want, "\n") != strings.Join(got, "\n") {
		t.Fatalf("transport.pb.go is stale; run scripts/gen_proto.sh go\nproto:\n%s\n\ngo:\n%s", strings.Join(want, "\n"), strings.Join(got, "\n"))
	}
	if File_pact_v1_transport_proto.Syntax() != protoreflect.Proto3 || File_pact_v1_transport_proto.Package() != "pact.v1" {
		t.Fatalf("unexpected syntax or package")
	}
}
