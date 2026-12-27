// gopactd is a node of a Blood Pact cluster in Go, on the unmodified
// go.etcd.io/raft/v3: a drop-in member of a cluster of pactd nodes, with
// pactd's flags where they mean the same. It exists to test that the two
// implementations interoperate (docs/interop.md); it is not a product.
package main

import (
	"errors"
	"fmt"
	"net"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/thevilledev/blood-pact/interop/go/gopact"
	"github.com/thevilledev/blood-pact/interop/go/kvsm"
)

const usage = `usage: gopactd --id N --data-dir DIR [--initial-cluster LIST | --join LIST] [options]

A Go node of a Blood Pact cluster, for testing mixed clusters. The options
are pactd's (see pactd --help): --initial-cluster, --join, --id, --data-dir,
--listen-peer, --listen-client, --advertise-client, --cluster-id, --tick-ms,
--election-ticks, --heartbeat-ticks, --snapshot-every, --keep-entries,
--no-pre-vote, --no-check-quorum, --max-connections (accepted, not enforced),
--request-timeout-ms, --log-level, --version, --help.

  --sabotage state         break one rule of the state machine, to show that
                           the mixed-cluster checks notice: a compare-and-swap
                           on a version also succeeds when the key is one
                           version further.

Exit: 0 stopped on SIGTERM or SIGINT; 1 could not start or stopped, and a
restart may help; 2 bad command line; 3 the store failed or the data
directory is not this node's.`

const (
	exitStopped = 0
	exitRetry   = 1
	exitUsage   = 2
	exitStore   = 3
)

type entry struct {
	id           uint64
	peer, client string
}

type flags struct {
	id              uint64
	dataDir         string
	initial, join   []entry
	listenPeer      string
	listenClient    string
	advertiseClient string
	clusterID       uint64
	tickMs          uint64
	electionTicks   uint64
	heartbeatTicks  uint64
	snapshotEvery   uint64
	keepEntries     uint64
	preVote         bool
	checkQuorum     bool
	maxConnections  uint64
	requestTimeout  uint64
	logLevel        int
	sabotage        string
}

func number(name, text string) (uint64, error) {
	if len(text) == 0 || len(text) > 19 {
		return 0, fmt.Errorf("%s: '%s' is not a number", name, text)
	}
	for _, c := range text {
		if c < '0' || c > '9' {
			return 0, fmt.Errorf("%s: '%s' is not a number", name, text)
		}
	}
	n, _ := strconv.ParseUint(text, 10, 64)
	return n, nil
}

func address(name, text string) (string, error) {
	if !gopact.ValidAddress(text) {
		return "", fmt.Errorf("%s: '%s' is not host:port", name, text)
	}
	return text, nil
}

// parseList reads ID=PEER/CLIENT,...; the client part may be left out.
func parseList(name, text string) ([]entry, error) {
	var out []entry
	for _, part := range strings.Split(text, ",") {
		item := strings.TrimSpace(part)
		if item == "" {
			continue
		}
		sides := strings.Split(item, "=")
		if len(sides) != 2 {
			return nil, fmt.Errorf("%s: '%s' is not ID=PEER/CLIENT", name, item)
		}
		id, err := number(name, sides[0])
		if err != nil {
			return nil, err
		}
		if id == 0 {
			return nil, fmt.Errorf("%s: a member's id must not be 0", name)
		}
		for _, e := range out {
			if e.id == id {
				return nil, fmt.Errorf("%s: member %d is listed twice", name, id)
			}
		}
		addrs := strings.Split(sides[1], "/")
		if len(addrs) > 2 {
			return nil, fmt.Errorf("%s: '%s' is not ID=PEER/CLIENT", name, item)
		}
		e := entry{id: id}
		if e.peer, err = address(name, addrs[0]); err != nil {
			return nil, err
		}
		if len(addrs) == 2 {
			if e.client, err = address(name, addrs[1]); err != nil {
				return nil, err
			}
		}
		out = append(out, e)
	}
	if len(out) == 0 {
		return nil, fmt.Errorf("%s: the list is empty", name)
	}
	return out, nil
}

var errHelp = errors.New("help")
var errVersion = errors.New("version")

func parse(args []string) (*flags, error) {
	f := &flags{clusterID: 1, tickMs: 100, electionTicks: 10, heartbeatTicks: 1, snapshotEvery: 10000, keepEntries: 5000,
		preVote: true, checkQuorum: true, maxConnections: 128, requestTimeout: 5000, logLevel: gopact.LevelInfo}
	for i := 0; i < len(args); {
		a := args[i]
		i++
		switch a {
		case "--help", "-h":
			return nil, errHelp
		case "--version":
			return nil, errVersion
		case "--no-pre-vote":
			f.preVote = false
			continue
		case "--no-check-quorum":
			f.checkQuorum = false
			continue
		}
		// Everything else takes a value: --name VALUE or --name=VALUE.
		name, value, inline := strings.Cut(a, "=")
		if !strings.HasPrefix(a, "--") {
			name, inline = a, false
		}
		switch name {
		case "--id", "--data-dir", "--initial-cluster", "--join", "--listen-peer", "--listen-client", "--advertise-client", "--cluster-id",
			"--tick-ms", "--election-ticks", "--heartbeat-ticks", "--snapshot-every", "--keep-entries", "--max-connections",
			"--request-timeout-ms", "--log-level", "--sabotage":
		default:
			return nil, fmt.Errorf("unknown option %s", name)
		}
		if !inline {
			if i >= len(args) {
				return nil, fmt.Errorf("%s needs a value", a)
			}
			value = args[i]
			i++
		}
		var err error
		switch name {
		case "--id":
			f.id, err = number(name, value)
		case "--data-dir":
			f.dataDir = value
		case "--initial-cluster":
			f.initial, err = parseList(name, value)
		case "--join":
			f.join, err = parseList(name, value)
		case "--listen-peer":
			f.listenPeer, err = address(name, value)
		case "--listen-client":
			f.listenClient, err = address(name, value)
		case "--advertise-client":
			f.advertiseClient, err = address(name, value)
		case "--cluster-id":
			f.clusterID, err = number(name, value)
		case "--tick-ms":
			f.tickMs, err = number(name, value)
		case "--election-ticks":
			f.electionTicks, err = number(name, value)
		case "--heartbeat-ticks":
			f.heartbeatTicks, err = number(name, value)
		case "--snapshot-every":
			f.snapshotEvery, err = number(name, value)
		case "--keep-entries":
			f.keepEntries, err = number(name, value)
		case "--max-connections":
			f.maxConnections, err = number(name, value)
		case "--request-timeout-ms":
			f.requestTimeout, err = number(name, value)
		case "--log-level":
			switch value {
			case "debug":
				f.logLevel = gopact.LevelDebug
			case "info":
				f.logLevel = gopact.LevelInfo
			case "warn":
				f.logLevel = gopact.LevelWarn
			case "error":
				f.logLevel = gopact.LevelError
			default:
				err = fmt.Errorf("--log-level: '%s' is not debug, info, warn or error", value)
			}
		case "--sabotage":
			if value != "state" {
				err = fmt.Errorf("--sabotage: '%s' is not state", value)
			}
			f.sabotage = value
		}
		if err != nil {
			return nil, err
		}
	}
	return f, f.finish()
}

// finish checks the flags against each other and fills in the defaults
// that depend on others.
func (f *flags) finish() error {
	switch {
	case f.id == 0:
		return errors.New("--id is needed, and not 0")
	case f.dataDir == "":
		return errors.New("--data-dir is needed")
	case len(f.initial) > 0 && len(f.join) > 0:
		return errors.New("--initial-cluster and --join exclude each other")
	case f.tickMs == 0 || f.tickMs > 60_000:
		return errors.New("--tick-ms must be between 1 and 60000")
	case f.heartbeatTicks == 0:
		return errors.New("--heartbeat-ticks must not be 0")
	case f.electionTicks <= f.heartbeatTicks:
		return errors.New("--election-ticks must be greater than --heartbeat-ticks")
	case f.snapshotEvery == 0:
		return errors.New("--snapshot-every must not be 0")
	case f.maxConnections == 0:
		return errors.New("--max-connections must not be 0")
	case f.requestTimeout == 0:
		return errors.New("--request-timeout-ms must not be 0")
	}
	ownPeer, ownClient := "", ""
	if len(f.initial) > 0 {
		found := false
		for _, e := range f.initial {
			if e.id == f.id {
				found, ownPeer, ownClient = true, e.peer, e.client
			}
		}
		if !found {
			return fmt.Errorf("--initial-cluster does not list this node, %d", f.id)
		}
	}
	for _, e := range f.join {
		if e.id == f.id {
			return fmt.Errorf("--join lists this node, %d: it names the members that exist already", f.id)
		}
	}
	if f.listenPeer == "" {
		f.listenPeer = "127.0.0.1:2380"
		if ownPeer != "" {
			f.listenPeer = ownPeer
		}
	}
	if f.listenClient == "" {
		f.listenClient = "127.0.0.1:2379"
		if ownClient != "" {
			f.listenClient = ownClient
		}
	}
	if f.advertiseClient == "" {
		f.advertiseClient = f.listenClient
		if ownClient != "" {
			f.advertiseClient = ownClient
		}
	}
	return nil
}

func members(es []entry) []kvsm.Member {
	var out []kvsm.Member
	for _, e := range es {
		out = append(out, kvsm.Member{ID: e.id, Address: e.peer})
	}
	return out
}

func serve(f *flags) int {
	log := &gopact.Log{Node: f.id, Out: os.Stderr, Level: f.logLevel}
	signals := make(chan os.Signal, 4)
	signal.Notify(signals, syscall.SIGTERM, syscall.SIGINT)
	peers, err := net.Listen("tcp", f.listenPeer)
	if err != nil {
		log.Error("cannot listen for peers", fmt.Sprintf(" address=%s error=%s", f.listenPeer, gopact.Quoted(err.Error())))
		return exitRetry
	}
	clients, err := net.Listen("tcp", f.listenClient)
	if err != nil {
		log.Error("cannot listen for clients", fmt.Sprintf(" address=%s error=%s", f.listenClient, gopact.Quoted(err.Error())))
		peers.Close()
		return exitRetry
	}
	known := []kvsm.Member{{ID: f.id, Address: f.advertiseClient}}
	for _, e := range f.initial {
		if e.id != f.id && e.client != "" {
			known = append(known, kvsm.Member{ID: e.id, Address: e.client})
		}
	}
	// A data directory that holds a node is a restart: the lists are not
	// read for the membership again.
	cfg := gopact.Config{
		Cluster: f.clusterID, ID: f.id, TickMs: f.tickMs, ElectionTicks: f.electionTicks, HeartbeatTicks: f.heartbeatTicks,
		PreVote: f.preVote, CheckQuorum: f.checkQuorum, SnapshotEvery: f.snapshotEvery, KeepEntries: f.keepEntries,
		Limits: kvsm.DefaultLimits(), First: members(f.initial), Join: members(f.join), Log: log,
	}
	if f.sabotage == "state" {
		kvsm.Sabotage = true
		log.Warn("sabotage: a compare-and-swap on a version also succeeds one version further", "")
	}
	s, err := gopact.Start(cfg, gopact.Options{Dir: f.dataDir, Clients: known, RequestTimeout: time.Duration(f.requestTimeout) * time.Millisecond}, peers, clients)
	if err != nil {
		peers.Close()
		clients.Close()
		var bad *gopact.ConfigError
		switch {
		case errors.As(err, &bad):
			log.Error("cannot start: the settings make no sense", " what="+gopact.Quoted(bad.What))
			return exitUsage
		case errors.Is(err, gopact.ErrNoData):
			log.Error("cannot start: the data directory holds no node; a new node needs --initial-cluster or --join", " data_dir="+gopact.Quoted(f.dataDir))
			return exitUsage
		case errors.Is(err, gopact.ErrWrongIdentity):
			log.Error("cannot start: the data directory belongs to another node", fmt.Sprintf(" data_dir=%s what=%s", gopact.Quoted(f.dataDir), gopact.Quoted(err.Error())))
			return exitStore
		default:
			log.Error("cannot start: the store did not open; it is damaged, unreadable or held by another process", fmt.Sprintf(" data_dir=%s what=%s", gopact.Quoted(f.dataDir), gopact.Quoted(err.Error())))
			return exitStore
		}
	}
	stopping := false
	for {
		select {
		case sig := <-signals:
			name := "SIGINT"
			if sig == syscall.SIGTERM {
				name = "SIGTERM"
			}
			if stopping {
				log.Warn("signal: already stopping", " signal="+name)
				continue
			}
			stopping = true
			log.Info("signal: stopping", " signal="+name)
			go func() {
				if s.Stop() != nil {
					os.Exit(exitStore)
				}
				os.Exit(exitStopped)
			}()
		case <-s.Done():
			if !stopping {
				// The loop ended by itself: the log or the state machine failed.
				_ = s.Stop()
				return exitStore
			}
			// Stop is on its way and exits the process.
			select {}
		}
	}
}

func main() {
	f, err := parse(os.Args[1:])
	switch {
	case errors.Is(err, errHelp):
		fmt.Println(usage)
		os.Exit(exitStopped)
	case errors.Is(err, errVersion):
		fmt.Println("gopactd " + gopact.Version)
		os.Exit(exitStopped)
	case err != nil:
		fmt.Fprintf(os.Stderr, "gopactd: %v\n", err)
		fmt.Fprintln(os.Stderr, "try: gopactd --help")
		os.Exit(exitUsage)
	}
	os.Exit(serve(f))
}
