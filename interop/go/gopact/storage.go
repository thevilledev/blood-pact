// Package gopact is a Go node of a Blood Pact cluster: etcd-io/raft's
// RawNode with a log on disk, the transport of proto/pact/v1/transport.proto
// over grpc-go, the runtime's replicated conventions and the key-value API
// of proto/pact/v1/kv.proto. It exists to show that a Blood node and a Go
// node are members of one cluster (docs/interop.md); cmd/gopactd is this
// package and a command line.
package gopact

import (
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"os"
	"path/filepath"

	"go.etcd.io/raft/v3"
	pb "go.etcd.io/raft/v3/raftpb"
	"google.golang.org/protobuf/proto"
)

var castagnoli = crc32.MakeTable(crc32.Castagnoli)

// Identity says whose a data directory is, and how often it has been
// started. The file is the one pactd writes (runtime.blood): PID1, cluster
// id, node id and boots (8 bytes each, big-endian), CRC-32C of those 28
// bytes.
type Identity struct {
	Cluster uint64
	ID      uint64
	Boots   uint64
}

// ErrWrongIdentity is a data directory of another node or another cluster.
var ErrWrongIdentity = errors.New("the data directory belongs to another node or another cluster")

func identityPath(dir string) string { return filepath.Join(dir, "identity") }

// ReadIdentity reads the identity of dir; ok is false when it has none.
func ReadIdentity(dir string) (who Identity, ok bool, err error) {
	raw, err := os.ReadFile(identityPath(dir))
	if errors.Is(err, os.ErrNotExist) {
		return Identity{}, false, nil
	}
	if err != nil {
		return Identity{}, false, err
	}
	if len(raw) != 32 || string(raw[:4]) != "PID1" {
		return Identity{}, false, fmt.Errorf("%s is not an identity file", identityPath(dir))
	}
	if binary.BigEndian.Uint32(raw[28:]) != crc32.Checksum(raw[:28], castagnoli) {
		return Identity{}, false, fmt.Errorf("%s is damaged", identityPath(dir))
	}
	return Identity{Cluster: binary.BigEndian.Uint64(raw[4:]), ID: binary.BigEndian.Uint64(raw[12:]), Boots: binary.BigEndian.Uint64(raw[20:])}, true, nil
}

func writeIdentity(dir string, who Identity) error {
	raw := []byte("PID1")
	raw = binary.BigEndian.AppendUint64(raw, who.Cluster)
	raw = binary.BigEndian.AppendUint64(raw, who.ID)
	raw = binary.BigEndian.AppendUint64(raw, who.Boots)
	raw = binary.BigEndian.AppendUint32(raw, crc32.Checksum(raw, castagnoli))
	return writeFileSynced(dir, "identity", raw)
}

// writeFileSynced replaces dir/name so that after a crash the file is the
// old one or the new one, whole: a temporary file, synced, renamed, the
// directory synced.
func writeFileSynced(dir, name string, data []byte) error {
	tmp := filepath.Join(dir, name+".tmp")
	f, err := os.OpenFile(tmp, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, 0o644)
	if err != nil {
		return err
	}
	if _, err := f.Write(data); err != nil {
		f.Close()
		return err
	}
	if err := f.Sync(); err != nil {
		f.Close()
		return err
	}
	if err := f.Close(); err != nil {
		return err
	}
	if err := os.Rename(tmp, filepath.Join(dir, name)); err != nil {
		return err
	}
	return syncDir(dir)
}

func syncDir(dir string) error {
	d, err := os.Open(dir)
	if err != nil {
		return err
	}
	defer d.Close()
	return d.Sync()
}

// The log on disk, in a format of this package's own.
//
// dir/wal is a sequence of records: length of the payload (4 bytes,
// big-endian), CRC-32C of kind and payload, kind (1 byte), payload.
//
//	kind 1  an entry (raftpb.Entry). An entry at or below the last index
//	        replaces the log from there on, as raft's storage contract says.
//	kind 2  the hard state (raftpb.HardState).
//	kind 3  the log starts over behind (index, term): a snapshot was
//	        installed, or the log was compacted.
//
// dir/snapshot is the newest snapshot (raftpb.Snapshot behind a CRC-32C),
// replaced by rename. A record that is cut short or fails its checksum ends
// the log: it is what a crash left of the last write, which was never
// acknowledged.
const (
	recEntry     = 1
	recHardState = 2
	recStart     = 3
)

// Disk is the durable state of a node: raft's MemoryStorage with every
// change written to the log first.
type Disk struct {
	dir string
	wal *os.File
	// Mem is what raft reads.
	Mem *raft.MemoryStorage
	buf []byte
}

func record(out []byte, kind byte, payload []byte) []byte {
	out = binary.BigEndian.AppendUint32(out, uint32(len(payload)))
	crc := crc32.Update(crc32.Checksum([]byte{kind}, castagnoli), castagnoli, payload)
	out = binary.BigEndian.AppendUint32(out, crc)
	out = append(out, kind)
	return append(out, payload...)
}

func startPayload(index, term uint64) []byte {
	out := binary.BigEndian.AppendUint64(nil, index)
	return binary.BigEndian.AppendUint64(out, term)
}

// OpenDisk opens the log in dir, or makes an empty one. It answers the
// stored snapshot, if any, for the state machine to start from.
func OpenDisk(dir string) (*Disk, *pb.Snapshot, error) {
	d := &Disk{dir: dir, Mem: raft.NewMemoryStorage()}
	var snap *pb.Snapshot
	raw, err := os.ReadFile(filepath.Join(dir, "snapshot"))
	switch {
	case errors.Is(err, os.ErrNotExist):
	case err != nil:
		return nil, nil, err
	default:
		if len(raw) < 4 || binary.BigEndian.Uint32(raw) != crc32.Checksum(raw[4:], castagnoli) {
			return nil, nil, errors.New("the stored snapshot is damaged")
		}
		snap = &pb.Snapshot{}
		if err := proto.Unmarshal(raw[4:], snap); err != nil {
			return nil, nil, fmt.Errorf("the stored snapshot does not decode: %w", err)
		}
	}
	walPath := filepath.Join(dir, "wal")
	raw, err = os.ReadFile(walPath)
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		return nil, nil, err
	}
	// Replay: where the log starts, its entries, the hard state.
	var startIndex, startTerm uint64
	var entries []*pb.Entry
	hard := &pb.HardState{}
	good := 0
	for at := 0; at+9 <= len(raw); {
		n := int(binary.BigEndian.Uint32(raw[at:]))
		if at+9+n > len(raw) {
			break
		}
		kind, payload := raw[at+8], raw[at+9:at+9+n]
		if binary.BigEndian.Uint32(raw[at+4:]) != crc32.Update(crc32.Checksum([]byte{kind}, castagnoli), castagnoli, payload) {
			break
		}
		switch kind {
		case recEntry:
			e := &pb.Entry{}
			if err := proto.Unmarshal(payload, e); err != nil {
				return nil, nil, fmt.Errorf("a log entry does not decode: %w", err)
			}
			last := startIndex + uint64(len(entries))
			switch {
			case e.GetIndex() <= startIndex:
				// Behind the start of the log: nothing to keep.
			case e.GetIndex() > last+1:
				return nil, nil, fmt.Errorf("the log has a gap: entry %d after %d", e.GetIndex(), last)
			default:
				entries = append(entries[:e.GetIndex()-startIndex-1], e)
			}
		case recHardState:
			hard = &pb.HardState{}
			if err := proto.Unmarshal(payload, hard); err != nil {
				return nil, nil, fmt.Errorf("the hard state does not decode: %w", err)
			}
		case recStart:
			if n != 16 {
				return nil, nil, errors.New("a start record of the log is malformed")
			}
			index, term := binary.BigEndian.Uint64(payload), binary.BigEndian.Uint64(payload[8:])
			last := startIndex + uint64(len(entries))
			if index >= startIndex && index <= last {
				entries = append([]*pb.Entry{}, entries[index-startIndex:]...)
			} else {
				entries = nil
			}
			startIndex, startTerm = index, term
		default:
			return nil, nil, fmt.Errorf("unknown record kind %d in the log", kind)
		}
		at += 9 + n
		good = at
	}
	// The snapshot and the log together. A snapshot that was installed is
	// on disk before the log says so: if the log does not hold the
	// snapshot's own entry, with its term, the log starts over behind it.
	if snap != nil {
		si, st := snap.GetMetadata().GetIndex(), snap.GetMetadata().GetTerm()
		last := startIndex + uint64(len(entries))
		fits := si == startIndex && st == startTerm
		if si > startIndex && si <= last && entries[si-startIndex-1].GetTerm() == st {
			fits = true
		}
		if si < startIndex {
			return nil, nil, fmt.Errorf("the log starts at %d, behind the stored snapshot at %d", startIndex, si)
		}
		if !fits {
			startIndex, startTerm, entries = si, st, nil
		}
		if hard.GetCommit() < si {
			hard.Commit = proto.Uint64(si)
		}
	}
	if startIndex > 0 {
		base := &pb.Snapshot{Metadata: &pb.SnapshotMetadata{Index: proto.Uint64(startIndex), Term: proto.Uint64(startTerm), ConfState: &pb.ConfState{}}}
		if snap != nil && snap.GetMetadata().GetIndex() == startIndex {
			base = snap
		}
		if err := d.Mem.ApplySnapshot(base); err != nil {
			return nil, nil, err
		}
	}
	if err := d.Mem.Append(entries); err != nil {
		return nil, nil, err
	}
	if snap != nil && snap.GetMetadata().GetIndex() > startIndex {
		if _, err := d.Mem.CreateSnapshot(snap.GetMetadata().GetIndex(), snap.GetMetadata().GetConfState(), snap.GetData()); err != nil {
			return nil, nil, err
		}
	}
	if err := d.Mem.SetHardState(hard); err != nil {
		return nil, nil, err
	}
	d.wal, err = os.OpenFile(walPath, os.O_RDWR|os.O_CREATE, 0o644)
	if err != nil {
		return nil, nil, err
	}
	// What a crash left of the last write goes.
	if good < len(raw) {
		if err := d.wal.Truncate(int64(good)); err != nil {
			return nil, nil, err
		}
	}
	if _, err := d.wal.Seek(0, io.SeekEnd); err != nil {
		return nil, nil, err
	}
	if err := d.sync(); err != nil {
		return nil, nil, err
	}
	return d, snap, syncDir(dir)
}

func (d *Disk) sync() error { return d.wal.Sync() }

func (d *Disk) saveSnapshotFile(snap *pb.Snapshot) error {
	raw, err := proto.Marshal(snap)
	if err != nil {
		return err
	}
	out := binary.BigEndian.AppendUint32(nil, crc32.Checksum(raw, castagnoli))
	return writeFileSynced(d.dir, "snapshot", append(out, raw...))
}

// Save makes one Ready durable: the snapshot, the entries and the hard
// state, in that order, synced if the Ready says it must be. Nothing of
// the Ready may leave the node before this returns.
func (d *Disk) Save(rd raft.Ready) error {
	installing := rd.Snapshot != nil && !raft.IsEmptySnap(rd.Snapshot)
	d.buf = d.buf[:0]
	if installing {
		if err := d.saveSnapshotFile(rd.Snapshot); err != nil {
			return err
		}
		d.buf = record(d.buf, recStart, startPayload(rd.Snapshot.GetMetadata().GetIndex(), rd.Snapshot.GetMetadata().GetTerm()))
		if err := d.Mem.ApplySnapshot(rd.Snapshot); err != nil {
			return err
		}
	}
	for _, e := range rd.Entries {
		raw, err := proto.Marshal(e)
		if err != nil {
			return err
		}
		d.buf = record(d.buf, recEntry, raw)
	}
	if rd.HardState != nil && !raft.IsEmptyHardState(rd.HardState) {
		raw, err := proto.Marshal(rd.HardState)
		if err != nil {
			return err
		}
		d.buf = record(d.buf, recHardState, raw)
	}
	if len(d.buf) > 0 {
		if _, err := d.wal.Write(d.buf); err != nil {
			return err
		}
		if rd.MustSync || installing {
			if err := d.sync(); err != nil {
				return err
			}
		}
	}
	if err := d.Mem.Append(rd.Entries); err != nil {
		return err
	}
	if rd.HardState != nil && !raft.IsEmptyHardState(rd.HardState) {
		return d.Mem.SetHardState(rd.HardState)
	}
	return nil
}

// Sync makes everything written so far durable.
func (d *Disk) Sync() error { return d.sync() }

// CreateSnapshot stores a snapshot of the state machine at index.
func (d *Disk) CreateSnapshot(index uint64, conf *pb.ConfState, data []byte) error {
	snap, err := d.Mem.CreateSnapshot(index, conf, data)
	if err != nil {
		return err
	}
	return d.saveSnapshotFile(snap)
}

// Compact drops the log up to and including index, and writes the log file
// anew without what was dropped.
func (d *Disk) Compact(index uint64) error {
	if err := d.Mem.Compact(index); err != nil {
		return err
	}
	term, err := d.Mem.Term(index)
	if err != nil {
		return err
	}
	last, err := d.Mem.LastIndex()
	if err != nil {
		return err
	}
	out := record(nil, recStart, startPayload(index, term))
	if last > index {
		ents, err := d.Mem.Entries(index+1, last+1, ^uint64(0))
		if err != nil {
			return err
		}
		for _, e := range ents {
			raw, err := proto.Marshal(e)
			if err != nil {
				return err
			}
			out = record(out, recEntry, raw)
		}
	}
	hard, _, err := d.Mem.InitialState()
	if err != nil {
		return err
	}
	raw, err := proto.Marshal(hard)
	if err != nil {
		return err
	}
	out = record(out, recHardState, raw)
	if err := writeFileSynced(d.dir, "wal", out); err != nil {
		return err
	}
	old := d.wal
	d.wal, err = os.OpenFile(filepath.Join(d.dir, "wal"), os.O_RDWR, 0o644)
	if err != nil {
		return err
	}
	old.Close()
	_, err = d.wal.Seek(0, io.SeekEnd)
	return err
}

// Close syncs and closes the log.
func (d *Disk) Close() error {
	err := d.wal.Sync()
	if cerr := d.wal.Close(); err == nil {
		err = cerr
	}
	return err
}
