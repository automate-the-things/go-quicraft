//go:build integration

package clusterproof

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	quicraft "github.com/jeremyhahn/go-quicraft/pkg"
	"github.com/jeremyhahn/go-quicraft/pkg/config"
	"github.com/jeremyhahn/go-quicraft/test/proposer"
)

const (
	// nodeChildEnv marks a test binary started as a replica process; the
	// spec's path is in nodeSpecEnv.
	nodeChildEnv = "QUICRAFT_CLUSTERPROOF_NODE"
	nodeSpecEnv  = "QUICRAFT_CLUSTERPROOF_SPEC"

	shardID = 1

	// electionRTT and heartbeatRTT are in RTTMillisecond ticks.
	electionRTT  = 50
	heartbeatRTT = 5

	// snapshotEntries is small so restarts recover from a snapshot plus a
	// compacted log, not only from a full log replay.
	snapshotEntries = 500

	// nodeOpTimeout bounds one put or read the node serves, retries included.
	nodeOpTimeout = 3 * time.Second
)

// nodeSpec is everything a replica process needs. The parent writes it as
// JSON and the child reads it back; a restart reuses the same spec, so the
// replica comes back on the same directories and addresses.
type nodeSpec struct {
	ReplicaID      uint64
	RaftAddr       string
	HTTPAddr       string
	WALDir         string
	NodeHostDir    string
	CAFile         string
	CertFile       string
	KeyFile        string
	RTTMillisecond uint64
	Members        map[uint64]string
	Identities     map[uint64]string
}

// loadMTLS reads a replica's CA, certificate and key files.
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

// hostConfig is a replica's Host configuration: the WAL fsyncs every write
// (NoSyncWAL false), so an acknowledged entry is on disk on a quorum.
func hostConfig(addr, walDir, nhDir string, rtt uint64, mtls *config.MTLSConfig) config.HostConfig {
	return config.HostConfig{
		WALDir:          walDir,
		NodeHostDir:     nhDir,
		RaftAddress:     addr,
		ListenAddress:   addr,
		RTTMillisecond:  rtt,
		DeploymentID:    1,
		NumWorkers:      1,
		MaxApplyWorkers: 1,
		NoSyncWAL:       false,
		TransportConfig: config.TransportConfig{MTLSConfig: mtls},
	}
}

// TestClusterproof_HostConfigSyncsWAL: a replica that does not sync its WAL
// may lose an acknowledged write on a kill, and the harness would then judge
// a setting no durable deployment runs.
func TestClusterproof_HostConfigSyncsWAL(t *testing.T) {
	if hostConfig("127.0.0.1:0", t.TempDir(), t.TempDir(), 1, nil).NoSyncWAL {
		t.Fatal("the harness runs its replicas with NoSyncWAL, want every WAL write synced")
	}
}

// shardConfig is the shard's configuration on every replica.
func shardConfig(replicaID uint64, ids map[uint64]string) config.Config {
	c := config.Config{
		ShardID:      shardID,
		ReplicaID:    replicaID,
		ElectionRTT:  electionRTT,
		HeartbeatRTT: heartbeatRTT,
	}
	c.SetDefaults()
	c.SnapshotEntries = snapshotEntries
	c.CompactionOverhead = snapshotEntries / 2
	c.MemberIdentities = ids
	return c
}

// snapStatus is a replica process's snapshot record since it started, as
// GET /snap answers it: the index of its latest snapshot save (Created) and
// of its latest log compaction (Compacted), from the Host's events, and the
// applied index carried by the snapshot its state machine restored
// (Recovered), with SMRecoveries counting the state machine's
// RecoverFromSnapshot calls. The Host raises no event for a restart's
// recovery from its own snapshot, so the state machine reports it. A zero
// index means no such event yet.
type snapStatus struct {
	Created      uint64
	Compacted    uint64
	Recovered    uint64
	SMRecoveries uint64
}

// snapRecord is a replica process's snapshot record, set by the Host's event
// listener and by the state machine.
type snapRecord struct {
	created, compacted, recovered, smRecoveries atomic.Uint64
}

// nodeSnap is this replica process's snapshot record.
var nodeSnap snapRecord

// listener is the Host event listener that fills the record. Compacted comes
// from OnLogDBCompacted, which fires only once the LogDB removed the
// compacted entries; OnLogCompacted fires when the in-memory log reader
// advances, even if the LogDB step then fails, so it is not recorded.
func (s *snapRecord) listener() *config.EventListener {
	return &config.EventListener{
		OnSnapshotCreated: func(i config.SnapshotInfo) { s.created.Store(i.Index) },
		OnLogDBCompacted:  func(i config.EventShardInfo) { s.compacted.Store(i.Index) },
	}
}

// status is the record as GET /snap answers it.
func (s *snapRecord) status() snapStatus {
	return snapStatus{
		Created:      s.created.Load(),
		Compacted:    s.compacted.Load(),
		Recovered:    s.recovered.Load(),
		SMRecoveries: s.smRecoveries.Load(),
	}
}

// preKillReady is the guard a victim's record must pass before the kill: a
// snapshot saved and the LogDB compacted in this process.
func preKillReady(s snapStatus) bool { return s.Created > 0 && s.Compacted > 0 }

// TestClusterproof_CheckerCompaction: only a LogDB compaction
// (OnLogDBCompacted) satisfies the pre-kill guard. OnLogCompacted fires when
// the in-memory log reader advances even if the LogDB step then fails, so a
// reader-only compaction must not count.
func TestClusterproof_CheckerCompaction(t *testing.T) {
	var rec snapRecord
	l := rec.listener()
	l.OnSnapshotCreated(config.SnapshotInfo{Index: 10})
	if l.OnLogCompacted != nil {
		l.OnLogCompacted(config.EventShardInfo{Index: 10})
	}
	if s := rec.status(); preKillReady(s) {
		t.Fatalf("reader-only compaction satisfied the pre-kill guard: record %+v", s)
	}
	if l.OnLogDBCompacted == nil {
		t.Fatal("the listener does not record OnLogDBCompacted")
	}
	l.OnLogDBCompacted(config.EventShardInfo{Index: 10})
	if s := rec.status(); !preKillReady(s) || s.Compacted != 10 {
		t.Fatalf("LogDB compaction through 10 left record %+v, want the pre-kill guard satisfied", s)
	}
}

// nodeDie reports a fatal child error on stderr (the child's log) and exits.
func nodeDie(format string, args ...any) {
	fmt.Fprintf(os.Stderr, "clusterproof node: FATAL: "+format+"\n", args...)
	os.Exit(2)
}

// TestClusterproof_Node is the replica process's entry point. The harness
// starts the test binary with nodeChildEnv set; run any other way it skips.
// It never returns: the harness SIGKILLs it.
func TestClusterproof_Node(t *testing.T) {
	if os.Getenv(nodeChildEnv) != "1" {
		t.Skip("replica process entry point; started by TestClusterproof_SIGKILL")
	}
	raw, err := os.ReadFile(os.Getenv(nodeSpecEnv))
	if err != nil {
		nodeDie("read spec: %v", err)
	}
	var spec nodeSpec
	if err := json.Unmarshal(raw, &spec); err != nil {
		nodeDie("decode spec: %v", err)
	}
	mtls, err := loadMTLS(spec.CAFile, spec.CertFile, spec.KeyFile)
	if err != nil {
		nodeDie("load mTLS: %v", err)
	}
	cfg := hostConfig(spec.RaftAddr, spec.WALDir, spec.NodeHostDir, spec.RTTMillisecond, mtls)
	cfg.EventListener = nodeSnap.listener()
	h, err := quicraft.NewHost(cfg, quicraft.WithoutEncryption())
	if err != nil {
		nodeDie("NewHost: %v", err)
	}
	if err := h.StartShard(spec.Members, false, newKVCreate(), shardConfig(spec.ReplicaID, spec.Identities)); err != nil {
		nodeDie("StartShard: %v", err)
	}

	// The parent is the only client. A replica orphaned by a parent that
	// died without killing it exits on its own.
	parent := os.Getppid()
	go func() {
		for {
			time.Sleep(500 * time.Millisecond)
			if os.Getppid() != parent {
				os.Exit(3)
			}
		}
	}()

	ln, err := (&net.ListenConfig{}).Listen(context.Background(), "tcp", spec.HTTPAddr)
	if err != nil {
		nodeDie("listen %s: %v", spec.HTTPAddr, err)
	}
	srv := &http.Server{Handler: nodeHandler(h), ReadHeaderTimeout: 5 * time.Second}
	nodeDie("serve: %v", srv.Serve(ln))
}

// nodeHandler serves the harness's four requests:
//
//	POST /put?k=K&v=V  commits put(K, V) through this replica; 200 only once
//	                   the entry is committed and applied
//	GET  /get?k=K      a linearizable read of K: 200 with the value, 404 when
//	                   K is absent
//	GET  /all          a linearizable read of the whole state, as JSON
//	GET  /snap         this process's snapshot record (snapStatus), as JSON
//
// A put or read that fails is a 503 with the error text, and an answer of the
// wrong type or one that cannot be encoded a 500; the harness never counts one
// as an acknowledgement. A put whose result is another entry's ends the process
// (putHandler).
func nodeHandler(h *quicraft.Host) http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("POST /put", putHandler(func(k, v string) (uint64, error) {
		// Pinned: the harness addresses this replica on purpose (it may be
		// a follower, which forwards to the leader), and Temporary retries
		// only what clears on its own, an election in flight included.
		res, err := proposer.TryWith(proposer.Pinned(h), shardID, encodePut(k, v), nodeOpTimeout, quicraft.Temporary)
		return res.Value, err
	}, nodeDie))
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
		b, err := json.Marshal(data)
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		_, _ = w.Write(b)
	})
	mux.HandleFunc("GET /snap", func(w http.ResponseWriter, _ *http.Request) {
		b, err := json.Marshal(nodeSnap.status())
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		_, _ = w.Write(b)
	})
	return mux
}

// putHandler serves POST /put with propose, which commits put(k, v) and
// returns its result. A proposal that fails is a 503: the harness does not
// count the put as acknowledged and goes on to its next write. A result that is not the hash of this put's own key and value (another
// entry's result) is a fault, not unavailability: die ends the process
// (nodeDie in a replica), so the harness fails the run on an exit it did
// not cause.
func putHandler(propose func(k, v string) (uint64, error), die func(format string, args ...any)) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		k, v := r.URL.Query().Get("k"), r.URL.Query().Get("v")
		got, err := propose(k, v)
		if err != nil {
			http.Error(w, err.Error(), http.StatusServiceUnavailable)
			return
		}
		if err := checkPutResult(k, v, got); err != nil {
			die("%v", err)
			return
		}
		w.WriteHeader(http.StatusOK)
	}
}

// TestClusterproof_CheckerPutResult: a wrong put result ends the replica
// process (die is called and nothing is answered), while a failed proposal
// stays a 503 and a correct result a 200.
func TestClusterproof_CheckerPutResult(t *testing.T) {
	serve := func(got uint64, err error) (*httptest.ResponseRecorder, string) {
		var died string
		hf := putHandler(func(string, string) (uint64, error) { return got, err },
			func(format string, args ...any) { died = fmt.Sprintf(format, args...) })
		rec := httptest.NewRecorder()
		hf(rec, httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/put?k=a&v=1", nil))
		return rec, died
	}
	rec, died := serve(putHash("b", "2"), nil)
	if !strings.Contains(died, "the hash of its own key and value") {
		t.Fatalf("a wrong put result did not end the process: die message %q", died)
	}
	if rec.Code == http.StatusServiceUnavailable || rec.Body.Len() != 0 {
		t.Fatalf("a wrong put result was answered (%d %q), want no answer", rec.Code, rec.Body.String())
	}
	if rec, died := serve(0, errors.New("no leader")); died != "" || rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("a failed proposal = (%d, die %q), want a 503 and no exit", rec.Code, died)
	}
	if rec, died := serve(putHash("a", "1"), nil); died != "" || rec.Code != http.StatusOK {
		t.Fatalf("a correct put result = (%d, die %q), want a 200", rec.Code, died)
	}
}
