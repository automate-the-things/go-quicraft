// Command node is one replica of the rolling-upgrade harness (test/upgrade).
// The harness builds it twice, once against the previous release candidate's
// packages and once against this tree, and runs both builds over the same
// directories. It may therefore import only the standard library and packages
// that exist, with the APIs used here, at the previous candidate.
//
// It reads a JSON spec from stdin, starts a Host with the
// WAL fsyncing every write, starts the shard, and serves the harness over
// HTTP:
//
//	POST /put?k=K&v=V  commits put(K, V); 200 only once committed and applied
//	GET  /get?k=K      a linearizable read of K: 200 with the value, 404 absent
//	GET  /local?k=K    a read of K from this replica's own state machine, with
//	                   no leader or quorum: 200 with the value, 404 absent
//	GET  /all          a linearizable read of the whole state, as JSON
//	GET  /snap         this process's snapshot record, as JSON
//	POST /snapshot     requests a snapshot and answers its index
//	GET  /term         this replica's view of the leader and term, as JSON
//	GET  /version      the commit this binary was built from (buildRef)
//
// SIGTERM closes the Host and exits 0; the harness SIGKILLs it otherwise.
package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"net"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"strconv"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	quicraft "github.com/jeremyhahn/go-quicraft/pkg"
	"github.com/jeremyhahn/go-quicraft/pkg/config"
	"github.com/jeremyhahn/go-quicraft/pkg/seal"
	"github.com/jeremyhahn/go-quicraft/pkg/sm"
	"github.com/jeremyhahn/go-quicraft/test/proposer"
)

// buildRef is the commit this binary was built from, set with
// -ldflags "-X main.buildRef=<sha>".
var buildRef = "unknown"

const (
	shardID = 1

	// electionRTT and heartbeatRTT are in RTTMillisecond ticks.
	electionRTT  = 50
	heartbeatRTT = 5

	// nodeOpTimeout bounds one put or read, retries included.
	nodeOpTimeout = 3 * time.Second
)

// spec is everything a replica needs; a restart, on either build, reuses it,
// so the replica comes back on the same directories and addresses.
type spec struct {
	ReplicaID      uint64
	RaftAddr       string
	HTTPAddr       string
	WALDir         string
	NodeHostDir    string
	CAFile         string
	CertFile       string
	KeyFile        string
	RTTMillisecond uint64
	// SnapshotEntries is the shard's automatic snapshot interval.
	SnapshotEntries uint64
	Members         map[uint64]string
	Identities      map[uint64]string
	// Encrypted turns at-rest encryption on: the barrier's sealed root key
	// is kept in SealedKeyFile, created on the first start and loaded on
	// every later one, and unsealed with Passphrase.
	Encrypted     bool
	SealedKeyFile string
	Passphrase    string
	// Isolated starts the host without a transport: the replica neither
	// sends to nor hears from a peer, so what it serves through /local it
	// recovered from its own directories, and no peer sees its campaigns.
	Isolated bool
}

// snapStatus is the process's snapshot record: the index of its latest
// snapshot save (Created) and LogDB compaction (Compacted), the applied index
// carried by the snapshot the state machine last restored (Recovered), the
// count of those restores (SMRecoveries) and the state machine's applied
// index (Applied). Zero means none yet.
type snapStatus struct {
	Created      uint64
	Compacted    uint64
	Recovered    uint64
	SMRecoveries uint64
	Applied      uint64
}

var (
	created, compacted, recovered, smRecoveries, applied atomic.Uint64
)

func die(format string, args ...any) {
	fmt.Fprintf(os.Stderr, "upgrade node: FATAL: "+format+"\n", args...)
	os.Exit(2)
}

func main() {
	if len(os.Args) != 1 {
		die("usage: node < spec.json")
	}
	raw, err := io.ReadAll(os.Stdin)
	if err != nil {
		die("read spec: %v", err)
	}
	var sp spec
	if err := json.Unmarshal(raw, &sp); err != nil {
		die("decode spec: %v", err)
	}
	fmt.Fprintf(os.Stderr, "upgrade node: replica %d build %s encrypted=%v\n", sp.ReplicaID, buildRef, sp.Encrypted)

	// The harness is the only client: a replica it left behind exits. This
	// runs from the start, so a replica held at a checkpoint exits too.
	parent := os.Getppid()
	go func() {
		for {
			time.Sleep(500 * time.Millisecond)
			if os.Getppid() != parent {
				os.Exit(3)
			}
		}
	}()

	mtls, err := loadMTLS(sp.CAFile, sp.CertFile, sp.KeyFile)
	if err != nil {
		die("load mTLS: %v", err)
	}
	cfg := config.HostConfig{
		WALDir:          sp.WALDir,
		NodeHostDir:     sp.NodeHostDir,
		RaftAddress:     sp.RaftAddr,
		ListenAddress:   sp.RaftAddr,
		RTTMillisecond:  sp.RTTMillisecond,
		DeploymentID:    1,
		NumWorkers:      1,
		MaxApplyWorkers: 1,
		NoSyncWAL:       false,
		TransportConfig: config.TransportConfig{MTLSConfig: mtls},
		EventListener: &config.EventListener{
			OnSnapshotCreated: func(i config.SnapshotInfo) { created.Store(i.Index) },
			OnLogDBCompacted:  func(i config.EventShardInfo) { compacted.Store(i.Index) },
		},
	}
	opts := []quicraft.HostOption{quicraft.WithoutEncryption()}
	if sp.Encrypted {
		b, err := openBarrier(sp)
		if err != nil {
			die("barrier: %v", err)
		}
		opts[0] = quicraft.WithBarrier(b)
	}
	if sp.Isolated {
		opts = append(opts, quicraft.WithoutTransport())
	}
	h, err := quicraft.NewHost(cfg, opts...)
	if err != nil {
		die("NewHost: %v", err)
	}
	checkpoint("host-open")
	sc := config.Config{
		ShardID:      shardID,
		ReplicaID:    sp.ReplicaID,
		ElectionRTT:  electionRTT,
		HeartbeatRTT: heartbeatRTT,
	}
	sc.SetDefaults()
	sc.SnapshotEntries = sp.SnapshotEntries
	sc.CompactionOverhead = sp.SnapshotEntries / 2
	sc.MemberIdentities = sp.Identities
	if err := h.StartShard(sp.Members, false, sm.NewCreateFunc(newKV), sc); err != nil {
		die("StartShard: %v", err)
	}
	// The harness SIGKILLs a replica held here (holdEnv=shard-started) to
	// crash it once StartShard has returned, with its WAL open and its
	// shard recovering, before it serves (#1537).
	checkpoint("shard-started")

	sigs := make(chan os.Signal, 1)
	signal.Notify(sigs, syscall.SIGTERM)
	go func() {
		<-sigs
		if err := h.Close(); err != nil {
			die("close: %v", err)
		}
		os.Exit(0)
	}()

	ln, err := (&net.ListenConfig{}).Listen(context.Background(), "tcp", sp.HTTPAddr)
	if err != nil {
		die("listen %s: %v", sp.HTTPAddr, err)
	}
	srv := &http.Server{Handler: handler(h), ReadHeaderTimeout: 5 * time.Second}
	die("serve: %v", srv.Serve(ln))
}

// holdRelease is never closed: a hold at a checkpoint ends only with the
// SIGKILL, and a hold that returns anyway is logged as passage beyond it.
var holdRelease = make(chan struct{})

// checkpoint reports a step of the start-up to the harness, which reads the
// replica's log for it. At the checkpoint holdEnv names, the process reports
// that it holds and blocks there for good: the harness SIGKILLs it at that
// exact step, before any later one runs (#1537).
func checkpoint(name string) {
	fmt.Fprintf(os.Stderr, "upgrade node: checkpoint %s\n", name)
	if os.Getenv(holdEnv) == name {
		fmt.Fprintf(os.Stderr, "upgrade node: holding at %s until killed\n", name)
		<-holdRelease
		// Logged the instant the hold returns, before any further work: the
		// harness fails a kill whose log carries it (#1537).
		fmt.Fprintf(os.Stderr, "upgrade node: past checkpoint %s\n", name)
	}
}

// holdEnv names the checkpoint at which the process blocks until killed;
// empty or unset, it holds at none.
const holdEnv = "UPGRADE_NODE_HOLD"

// loadMTLS reads the replica's CA, certificate and key files.
func loadMTLS(caFile, certFile, keyFile string) (*config.MTLSConfig, error) {
	var m config.MTLSConfig
	for _, f := range []struct {
		path string
		dst  *[]byte
	}{{caFile, &m.CACert}, {certFile, &m.Cert}, {keyFile, &m.Key}} {
		b, err := os.ReadFile(f.path)
		if err != nil {
			return nil, err
		}
		*f.dst = b
	}
	return &m, nil
}

// openBarrier returns an unsealed barrier: a new root key on the first start,
// the persisted one after. Every state the barrier persists is written to
// SealedKeyFile atomically, so a SIGKILL leaves the previous or the new state.
func openBarrier(sp spec) (*seal.Barrier, error) {
	cfg := seal.DefaultBarrierConfig(1)
	cfg.StatePersister = func(k *seal.SealedRootKey) error { return writeSealed(sp.SealedKeyFile, k) }
	b, err := seal.NewBarrier(cfg)
	if err != nil {
		return nil, err
	}
	ctx := context.Background()
	strategy, err := seal.NewSoftwareStrategy(ctx, []byte(sp.Passphrase))
	if err != nil {
		return nil, err
	}
	raw, err := os.ReadFile(sp.SealedKeyFile)
	switch {
	case errors.Is(err, os.ErrNotExist):
		if err := b.Initialize(ctx, strategy, seal.Credentials{}); err != nil {
			return nil, fmt.Errorf("initialize: %w", err)
		}
		if err := writeSealed(sp.SealedKeyFile, b.SealedRootKeyData()); err != nil {
			return nil, err
		}
	case err != nil:
		return nil, err
	default:
		var k seal.SealedRootKey
		if err := json.Unmarshal(raw, &k); err != nil {
			return nil, fmt.Errorf("decode sealed root key: %w", err)
		}
		if err := b.SetSealedRootKey(&k); err != nil {
			return nil, fmt.Errorf("set sealed root key: %w", err)
		}
		if err := b.Unseal(ctx, strategy, seal.Credentials{}); err != nil {
			return nil, fmt.Errorf("unseal: %w", err)
		}
	}
	if b.IsSealed() || b.IsPlaintextMode() {
		return nil, errors.New("barrier not unsealed with a root key")
	}
	return b, nil
}

// writeSealed writes k to path through a synced temporary file and a rename.
func writeSealed(path string, k *seal.SealedRootKey) error {
	if k == nil {
		return errors.New("nil sealed root key")
	}
	b, err := json.Marshal(k)
	if err != nil {
		return err
	}
	tmp := path + ".tmp"
	f, err := os.OpenFile(tmp, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o600)
	if err != nil {
		return err
	}
	if _, err := f.Write(b); err != nil {
		return errors.Join(err, f.Close())
	}
	if err := f.Sync(); err != nil {
		return errors.Join(err, f.Close())
	}
	if err := f.Close(); err != nil {
		return err
	}
	if err := os.Rename(tmp, path); err != nil {
		return err
	}
	d, err := os.Open(filepath.Dir(path))
	if err != nil {
		return err
	}
	return errors.Join(d.Sync(), d.Close())
}

// termStatus is the GET /term answer.
type termStatus struct {
	Leader uint64
	Term   uint64
	Valid  bool
}

func handler(h *quicraft.Host) http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("POST /put", func(w http.ResponseWriter, r *http.Request) {
		k, v := r.URL.Query().Get("k"), r.URL.Query().Get("v")
		res, err := proposer.TryWith(proposer.Pinned(h), shardID, encodePut(k, v), nodeOpTimeout, quicraft.Temporary)
		if err == nil && res.Value != uint64(len(v)) {
			err = fmt.Errorf("put(%s) acknowledged with Value=%d, want %d", k, res.Value, len(v))
		}
		if err != nil {
			http.Error(w, err.Error(), http.StatusServiceUnavailable)
			return
		}
		w.WriteHeader(http.StatusOK)
	})
	mux.HandleFunc("GET /get", func(w http.ResponseWriter, r *http.Request) {
		out, err := proposer.TryReadWith(proposer.Pinned(h), shardID, r.URL.Query().Get("k"), nodeOpTimeout, quicraft.Temporary)
		if err != nil {
			http.Error(w, err.Error(), http.StatusServiceUnavailable)
			return
		}
		res, ok := out.(lookupResult)
		if !ok {
			http.Error(w, fmt.Sprintf("read answered %T", out), http.StatusInternalServerError)
			return
		}
		if !res.Found {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		_, _ = w.Write([]byte(res.Value))
	})
	// /local reads the replica's own state machine, without a leader or a
	// quorum: on an isolated replica, only what it recovered locally.
	mux.HandleFunc("GET /local", func(w http.ResponseWriter, r *http.Request) {
		ctx, cancel := context.WithTimeout(r.Context(), nodeOpTimeout)
		defer cancel()
		out, err := h.StaleRead(ctx, shardID, r.URL.Query().Get("k"))
		if err != nil {
			http.Error(w, err.Error(), http.StatusServiceUnavailable)
			return
		}
		res, ok := out.(lookupResult)
		if !ok {
			http.Error(w, fmt.Sprintf("read answered %T", out), http.StatusInternalServerError)
			return
		}
		if !res.Found {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		_, _ = w.Write([]byte(res.Value))
	})
	mux.HandleFunc("GET /all", func(w http.ResponseWriter, _ *http.Request) {
		out, err := proposer.TryReadWith(proposer.Pinned(h), shardID, allKeys{}, nodeOpTimeout, quicraft.Temporary)
		if err != nil {
			http.Error(w, err.Error(), http.StatusServiceUnavailable)
			return
		}
		data, ok := out.(map[string]string)
		if !ok {
			http.Error(w, fmt.Sprintf("read answered %T", out), http.StatusInternalServerError)
			return
		}
		writeJSON(w, data)
	})
	mux.HandleFunc("GET /snap", func(w http.ResponseWriter, _ *http.Request) {
		writeJSON(w, snapStatus{
			Created:      created.Load(),
			Compacted:    compacted.Load(),
			Recovered:    recovered.Load(),
			SMRecoveries: smRecoveries.Load(),
			Applied:      applied.Load(),
		})
	})
	mux.HandleFunc("POST /snapshot", func(w http.ResponseWriter, r *http.Request) {
		ctx, cancel := context.WithTimeout(r.Context(), 30*time.Second)
		defer cancel()
		idx, err := h.SyncRequestSnapshot(ctx, shardID, quicraft.SnapshotOption{})
		if err != nil {
			http.Error(w, err.Error(), http.StatusServiceUnavailable)
			return
		}
		_, _ = w.Write([]byte(strconv.FormatUint(idx, 10)))
	})
	// /term is the replica's own view of the shard's leader and term.
	mux.HandleFunc("GET /term", func(w http.ResponseWriter, _ *http.Request) {
		leader, term, valid, err := h.LeaderIDAndTerm(shardID)
		if err != nil {
			http.Error(w, err.Error(), http.StatusServiceUnavailable)
			return
		}
		writeJSON(w, termStatus{Leader: leader, Term: term, Valid: valid})
	})
	mux.HandleFunc("GET /version", func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte(buildRef))
	})
	return mux
}

func writeJSON(w http.ResponseWriter, v any) {
	b, err := json.Marshal(v)
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	_, _ = w.Write(b)
}

// kvSep separates a put's key from its value in a proposal.
const kvSep = 0

func encodePut(key, value string) []byte {
	b := make([]byte, 0, len(key)+1+len(value))
	b = append(b, key...)
	b = append(b, kvSep)
	return append(b, value...)
}

func decodePut(cmd []byte) (string, string, error) {
	i := bytes.IndexByte(cmd, kvSep)
	if i < 0 {
		return "", "", fmt.Errorf("put without a separator: %q", cmd)
	}
	return string(cmd[:i]), string(cmd[i+1:]), nil
}

// allKeys is the query for a copy of the whole state; a string query reads
// one key.
type allKeys struct{}

type lookupResult struct {
	Value string
	Found bool
}

// kv is a last-write-wins string map with a JSON snapshot. The snapshot
// format is this program's, so both builds read each other's snapshots.
type kv struct {
	mu   sync.RWMutex
	data map[string]string
	last uint64
}

type kvSnapshot struct {
	Applied uint64
	Data    map[string]string
}

var _ sm.StateMachine = (*kv)(nil)

func newKV(uint64, uint64) sm.StateMachine { return &kv{data: map[string]string{}} }

func (s *kv) Update(_ context.Context, entries []sm.Entry, results []sm.Result) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	for i, e := range entries {
		// An entry at or below the last applied index is applied twice or out
		// of order: the replica's state is no longer the log's, so the shard
		// stops with the error rather than serve it.
		if e.Index <= s.last {
			return fmt.Errorf("apply order: entry index %d does not rise above the last applied index %d", e.Index, s.last)
		}
		k, v, err := decodePut(e.Cmd)
		if err != nil {
			return err
		}
		s.data[k] = v
		s.last = e.Index
		results[i] = sm.Result{Value: uint64(len(v))}
	}
	applied.Store(s.last)
	return nil
}

func (s *kv) Lookup(_ context.Context, query interface{}) (interface{}, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	switch q := query.(type) {
	case allKeys:
		return maps.Clone(s.data), nil
	case string:
		v, ok := s.data[q]
		return lookupResult{Value: v, Found: ok}, nil
	default:
		return nil, fmt.Errorf("unknown query %T", query)
	}
}

func (s *kv) SaveSnapshot(_ context.Context, w io.Writer, _ <-chan struct{}) error {
	s.mu.RLock()
	b, err := json.Marshal(kvSnapshot{Applied: s.last, Data: s.data})
	s.mu.RUnlock()
	if err != nil {
		return err
	}
	_, err = w.Write(b)
	return err
}

func (s *kv) RecoverFromSnapshot(_ context.Context, r io.Reader, _ <-chan struct{}) error {
	b, err := io.ReadAll(r)
	if err != nil {
		return err
	}
	var snap kvSnapshot
	if err := json.Unmarshal(b, &snap); err != nil {
		return err
	}
	if snap.Data == nil {
		snap.Data = map[string]string{}
	}
	s.mu.Lock()
	s.data, s.last = snap.Data, snap.Applied
	s.mu.Unlock()
	applied.Store(snap.Applied)
	recovered.Store(snap.Applied)
	smRecoveries.Add(1)
	return nil
}

func (s *kv) Close(context.Context) error { return nil }
