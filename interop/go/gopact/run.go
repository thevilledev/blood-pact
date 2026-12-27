package gopact

import (
	"fmt"
	"net"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/thevilledev/blood-pact/interop/go/kvsm"
)

// Server is one whole node: the loop, the transport for the peers and the
// API for the clients.
type Server struct {
	Node      *Node
	Transport *Transport
	API       *API
	log       *Log
	clients   []kvsm.Member
	peerPort  int
	lock      *os.File
	quit      chan struct{}
	loopDone  chan error
}

// Options are what a Server needs beside the node's Config.
type Options struct {
	Dir string
	// Clients are the client addresses known from the command line: this
	// node's own, and those of the first members. Whoever leads writes the
	// ones the cluster does not have yet into the replicated member table.
	Clients        []kvsm.Member
	RequestTimeout time.Duration
}

// ErrLocked is a data directory held by another running process.
var ErrLocked = fmt.Errorf("the data directory is held by another process")

// Start opens the node in o.Dir and serves peers and clients on the two
// listeners. The listeners are the server's from here on.
func Start(cfg Config, o Options, peers, clients net.Listener) (*Server, error) {
	if err := os.MkdirAll(o.Dir, 0o755); err != nil {
		return nil, err
	}
	lock, err := os.OpenFile(filepath.Join(o.Dir, "lock"), os.O_RDWR|os.O_CREATE, 0o644)
	if err != nil {
		return nil, err
	}
	if err := syscall.Flock(int(lock.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		lock.Close()
		return nil, ErrLocked
	}
	tr := NewTransport(cfg.Cluster, cfg.ID)
	n, err := Open(o.Dir, cfg, tr)
	if err != nil {
		lock.Close()
		return nil, err
	}
	s := &Server{Node: n, Transport: tr, API: NewAPI(n, o.RequestTimeout), log: cfg.Log, clients: o.Clients, lock: lock, quit: make(chan struct{}), loopDone: make(chan error, 1)}
	if a, ok := peers.Addr().(*net.TCPAddr); ok {
		s.peerPort = a.Port
	}
	clientPort := 0
	if a, ok := clients.Addr().(*net.TCPAddr); ok {
		clientPort = a.Port
	}
	st := n.status()
	s.log.Info("serving", fmt.Sprintf(" version=%s implementation=go cluster=%d peer_port=%d client_port=%d boots=%d applied=%d last=%d voters=%s",
		Version, cfg.Cluster, s.peerPort, clientPort, st.Boots, st.Applied, st.Last, idsText(st.Voters)))
	go func() { _ = tr.Serve(peers) }()
	go func() { _ = s.API.Serve(clients) }()
	go func() { s.loopDone <- n.Run() }()
	go s.keep()
	return s, nil
}

// Done is closed once the node's loop has ended, by Stop or by itself.
func (s *Server) Done() <-chan struct{} { return s.Node.Stopped() }

// Stop stops the server in order: no new connections, the requests in hand
// answered, the loop ended, the transport stopped, the log closed. It
// answers why the loop ended by itself, or nil.
func (s *Server) Stop() error {
	select {
	case <-s.quit:
	default:
		close(s.quit)
	}
	s.log.Info("stopping: no new connections, answering what is in hand", fmt.Sprintf(" open=%d", s.API.open.Load()))
	s.API.Stop(5 * time.Second)
	s.Node.Stop()
	err := <-s.loopDone
	s.loopDone <- err
	s.Transport.Stop()
	s.lock.Close()
	if err != nil {
		s.log.Error("failed: the node stopped by itself", " error="+Quoted(err.Error()))
		return err
	}
	s.log.Info("stopped: the store is closed", fmt.Sprintf(" requests=%d faults=%d connections=%d", s.API.Requests.Load(), s.API.Faults.Load(), s.API.Accepted.Load()))
	return nil
}

func idsText(ids []uint64) string {
	parts := make([]string, len(ids))
	for i, id := range ids {
		parts[i] = strconv.FormatUint(id, 10)
	}
	return strings.Join(parts, ",")
}

// keep looks after the node from beside the loop: writes missing client
// addresses when this node leads, and logs what an operator wants to see
// (pkg/pact/kv/node.blood, keep).
func (s *Server) keep() {
	id := s.Node.cfg.ID
	voters, learners := "", ""
	misplaced, removed := false, false
	for {
		select {
		case <-s.quit:
			return
		case <-s.Node.Stopped():
			return
		case <-time.After(500 * time.Millisecond):
		}
		ans := s.Node.Do(Request{Kind: GetStatus}, time.Now().Add(time.Second))
		if ans.Kind != StatusAnswer {
			continue
		}
		st := ans.Status
		if v, l := idsText(st.Voters), idsText(st.Learners); v != voters || l != learners {
			voters, learners = v, l
			s.log.Info("members", fmt.Sprintf(" voters=%s learners=%s applied=%d", voters, learners, st.Applied))
		}
		if !misplaced {
			for _, m := range st.Members {
				if m.ID != id || !ValidAddress(m.Address) {
					continue
				}
				port, _ := strconv.Atoi(m.Address[strings.LastIndexByte(m.Address, ':')+1:])
				if port != s.peerPort {
					misplaced = true
					s.log.Warn("this node listens for its peers on another port than the cluster has for it; the other members cannot reach it", fmt.Sprintf(" listening=%d known=%s", s.peerPort, Quoted(m.Address)))
				}
			}
		}
		if st.Removed && !removed {
			removed = true
			s.log.Warn("this node has been removed from the cluster; it serves nothing more and can be stopped", fmt.Sprintf(" applied=%d", st.Applied))
		}
		if !st.IsLeader {
			continue
		}
		ans = s.Node.Do(Request{Kind: Peek, Query: func(store *kvsm.Store) any { return store.Members() }}, time.Now().Add(time.Second))
		if ans.Kind != Read {
			continue
		}
		for _, m := range ans.Value.([]kvsm.MemberInfo) {
			for _, k := range s.clients {
				if k.ID != m.ID || k.Address == "" {
					continue
				}
				if m.Client == "" || (m.ID == id && m.Client != k.Address) {
					c := kvsm.Command{Kind: kvsm.SetClientAddress, ID: m.ID, Address: k.Address}
					if a := s.Node.Do(Request{Kind: Propose, Data: c.Encode()}, time.Now().Add(2*time.Second)); a.Kind == Applied {
						s.log.Info("client address recorded", fmt.Sprintf(" member=%d address=%s", m.ID, k.Address))
					}
				}
			}
		}
	}
}
