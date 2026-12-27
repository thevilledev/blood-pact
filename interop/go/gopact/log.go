package gopact

import (
	"fmt"
	"io"
	"strings"
	"sync"
	"time"

	"go.etcd.io/raft/v3"
)

// Log writes log lines in logfmt, as pactd does:
// ts=... level=info node=1 msg="..." key=value.
type Log struct {
	Node  uint64
	Out   io.Writer
	Level int
	mu    sync.Mutex
}

// The levels of a log line.
const (
	LevelDebug = iota
	LevelInfo
	LevelWarn
	LevelError
	LevelNone
)

// Quoted is text between double quotes, with what would break the line
// escaped.
func Quoted(text string) string {
	var b strings.Builder
	b.WriteByte('"')
	for i := 0; i < len(text); i++ {
		switch c := text[i]; c {
		case '"':
			b.WriteString(`\"`)
		case '\\':
			b.WriteString(`\\`)
		case '\n':
			b.WriteString(`\n`)
		case '\r':
			b.WriteString(`\r`)
		case '\t':
			b.WriteString(`\t`)
		default:
			b.WriteByte(c)
		}
	}
	b.WriteByte('"')
	return b.String()
}

func (l *Log) write(level int, name, msg, rest string) {
	if l == nil || l.Out == nil || level < l.Level {
		return
	}
	line := fmt.Sprintf("ts=%s level=%s node=%d msg=%s%s\n", time.Now().UTC().Format("2006-01-02T15:04:05.000000000Z"), name, l.Node, Quoted(msg), rest)
	l.mu.Lock()
	io.WriteString(l.Out, line)
	l.mu.Unlock()
}

// Info writes one line; rest is " key=value ...", or empty.
func (l *Log) Info(msg, rest string)  { l.write(LevelInfo, "info", msg, rest) }
func (l *Log) Warn(msg, rest string)  { l.write(LevelWarn, "warn", msg, rest) }
func (l *Log) Error(msg, rest string) { l.write(LevelError, "error", msg, rest) }
func (l *Log) Debug(msg, rest string) { l.write(LevelDebug, "debug", msg, rest) }

// raftLogger passes the core's log lines on, as pactd does with src=raft.
// A panic of the core is one here too.
type raftLogger struct{ log *Log }

var _ raft.Logger = raftLogger{}

func (r raftLogger) Debug(v ...any) { r.log.Debug(fmt.Sprint(v...), " src=raft") }
func (r raftLogger) Debugf(format string, v ...any) {
	r.log.Debug(fmt.Sprintf(format, v...), " src=raft")
}
func (r raftLogger) Info(v ...any) { r.log.Info(fmt.Sprint(v...), " src=raft") }
func (r raftLogger) Infof(format string, v ...any) {
	r.log.Info(fmt.Sprintf(format, v...), " src=raft")
}
func (r raftLogger) Warning(v ...any) { r.log.Warn(fmt.Sprint(v...), " src=raft") }
func (r raftLogger) Warningf(format string, v ...any) {
	r.log.Warn(fmt.Sprintf(format, v...), " src=raft")
}
func (r raftLogger) Error(v ...any) { r.log.Error(fmt.Sprint(v...), " src=raft") }
func (r raftLogger) Errorf(format string, v ...any) {
	r.log.Error(fmt.Sprintf(format, v...), " src=raft")
}
func (r raftLogger) Fatal(v ...any) {
	r.log.Error(fmt.Sprint(v...), " src=raft")
	panic(fmt.Sprint(v...))
}
func (r raftLogger) Fatalf(format string, v ...any) {
	r.log.Error(fmt.Sprintf(format, v...), " src=raft")
	panic(fmt.Sprintf(format, v...))
}
func (r raftLogger) Panic(v ...any) {
	r.log.Error(fmt.Sprint(v...), " src=raft")
	panic(fmt.Sprint(v...))
}
func (r raftLogger) Panicf(format string, v ...any) {
	r.log.Error(fmt.Sprintf(format, v...), " src=raft")
	panic(fmt.Sprintf(format, v...))
}
