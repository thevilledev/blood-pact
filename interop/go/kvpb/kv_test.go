package kvpb

import (
	"fmt"
	"os"
	"regexp"
	"sort"
	"strings"
	"testing"

	"google.golang.org/protobuf/reflect/protoreflect"
)

const protoFile = "../../../proto/pact/v1/kv.proto"

var (
	messageRE = regexp.MustCompile(`^message (\w+) \{\}?$`)
	enumRE    = regexp.MustCompile(`^enum (\w+) \{$`)
	fieldRE   = regexp.MustCompile(`^\s+(repeated )?(\w+) (\w+) = (\d+);$`)
	valueRE   = regexp.MustCompile(`^\s+(\w+) = (\d+);$`)
	rpcRE     = regexp.MustCompile(`^\s+rpc (\w+)\((\w+)\) returns \((\w+)\);$`)
)

// shapeOfProto lists what the schema declares: one line per message,
// field, enum value and call.
func shapeOfProto(t *testing.T) []string {
	raw, err := os.ReadFile(protoFile)
	if err != nil {
		t.Fatal(err)
	}
	var out []string
	message, enum := "", ""
	for _, line := range strings.Split(string(raw), "\n") {
		if m := messageRE.FindStringSubmatch(line); m != nil {
			out = append(out, "message "+m[1])
			if !strings.HasSuffix(line, "}") {
				message = m[1]
			}
		} else if m := enumRE.FindStringSubmatch(line); m != nil {
			enum = m[1]
			out = append(out, "enum "+enum)
		} else if m := fieldRE.FindStringSubmatch(line); m != nil && message != "" {
			out = append(out, fmt.Sprintf("field %s.%s %s%s = %s", message, m[3], m[1], m[2], m[4]))
		} else if m := valueRE.FindStringSubmatch(line); m != nil && enum != "" {
			out = append(out, fmt.Sprintf("value %s.%s = %s", enum, m[1], m[2]))
		} else if m := rpcRE.FindStringSubmatch(line); m != nil {
			out = append(out, fmt.Sprintf("rpc %s(%s) returns (%s)", m[1], m[2], m[3]))
		} else if line == "}" {
			message, enum = "", ""
		}
	}
	sort.Strings(out)
	return out
}

func shapeOfGo() []string {
	var out []string
	fd := File_pact_v1_kv_proto
	for i := 0; i < fd.Messages().Len(); i++ {
		md := fd.Messages().Get(i)
		out = append(out, "message "+string(md.Name()))
		for j := 0; j < md.Fields().Len(); j++ {
			f := md.Fields().Get(j)
			kind := f.Kind().String()
			switch f.Kind() {
			case protoreflect.MessageKind:
				kind = string(f.Message().Name())
			case protoreflect.EnumKind:
				kind = string(f.Enum().Name())
			}
			if f.IsList() {
				kind = "repeated " + kind
			}
			out = append(out, fmt.Sprintf("field %s.%s %s = %d", md.Name(), f.Name(), kind, f.Number()))
		}
	}
	for i := 0; i < fd.Enums().Len(); i++ {
		ed := fd.Enums().Get(i)
		out = append(out, "enum "+string(ed.Name()))
		for j := 0; j < ed.Values().Len(); j++ {
			v := ed.Values().Get(j)
			out = append(out, fmt.Sprintf("value %s.%s = %d", ed.Name(), v.Name(), v.Number()))
		}
	}
	for i := 0; i < fd.Services().Len(); i++ {
		sd := fd.Services().Get(i)
		for j := 0; j < sd.Methods().Len(); j++ {
			m := sd.Methods().Get(j)
			out = append(out, fmt.Sprintf("rpc %s(%s) returns (%s)", m.Name(), m.Input().Name(), m.Output().Name()))
		}
	}
	sort.Strings(out)
	return out
}

// kv.pb.go is generated from proto/pact/v1/kv.proto with protoc
// (scripts/gen_proto.sh go), which CI does not have. This notices when the
// schema has changed and the Go code has not: every message, field, number,
// type, enum value and call of the one must be in the other.
func TestGeneratedCodeMatchesProto(t *testing.T) {
	want := shapeOfProto(t)
	got := shapeOfGo()
	if len(want) < 150 {
		t.Fatalf("read only %d declarations from %s", len(want), protoFile)
	}
	if strings.Join(want, "\n") != strings.Join(got, "\n") {
		w, g := map[string]bool{}, map[string]bool{}
		for _, l := range want {
			w[l] = true
		}
		for _, l := range got {
			g[l] = true
		}
		var diff []string
		for _, l := range want {
			if !g[l] {
				diff = append(diff, "only in the proto: "+l)
			}
		}
		for _, l := range got {
			if !w[l] {
				diff = append(diff, "only in the Go code: "+l)
			}
		}
		t.Fatalf("kv.pb.go is stale; run scripts/gen_proto.sh go\n%s", strings.Join(diff, "\n"))
	}
	if fd := File_pact_v1_kv_proto; fd.Syntax() != protoreflect.Proto3 || fd.Package() != "pact.v1" {
		t.Fatalf("unexpected syntax or package")
	}
}
