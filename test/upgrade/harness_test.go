//go:build integration

// Package upgrade proves a rolling upgrade between two builds. The node
// program in ./node is built against the previous release candidate and
// against this tree (build.sh, run by `make test-upgrade`); the tests start
// three replicas on the old build with the WAL fsyncing every write, restart
// them one by one on the new build over the same directories under constant
// writes, and check that every acknowledged write is on every replica, that
// linearizable reads stay linearizable, and that snapshots cross builds in
// both directions.
package upgrade

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"math/rand/v2"
	"net"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	quicraft "github.com/jeremyhahn/go-quicraft/pkg"
	"github.com/jeremyhahn/go-quicraft/pkg/config"
	"github.com/jeremyhahn/go-quicraft/test/netport"
	"github.com/jeremyhahn/go-quicraft/test/testpki"
)

const (
	replicas = 3
	// serveWait bounds a replica's start (process, WAL replay, election)
	// and a convergence on the acknowledged writes.
	serveWait = 60 * time.Second
	// stopWait bounds a graceful stop (SIGTERM, Host.Close).
	stopWait = 30 * time.Second
	// snapWait bounds a wait on a replica's snapshot record.
	snapWait = 2 * time.Minute
	// warmupAcks is how many writes the old cluster acknowledges before the
	// first restart.
	warmupAcks = 50
	// snapshotEntries is small so the log is compacted within seconds of
	// writes and a lagging replica must catch up from a snapshot.
	snapshotEntries = 200
	rttMillisecond  = 20
	// isolationWait is how long an isolated replica runs before its
	// transport boundary is checked: several election timeouts of 50 ticks.
	isolationWait = 5 * time.Second
	writers       = 4
	readers       = 2
)

// The environment build.sh prints; `make test-upgrade` passes it.
const (
	envOldBin = "UPGRADE_OLD_BIN"
	envOldRef = "UPGRADE_OLD_REF"
	envNewBin = "UPGRADE_NEW_BIN"
	envNewRef = "UPGRADE_NEW_REF"
)

// build is one compiled node program and the commit it reports.
type build struct {
	name string // "old" or "new"
	bin  string
	ref  string
}

// builds reads the two builds from the environment and fails the test,
// naming the variable, when one is missing: the harness never skips.
func builds(t *testing.T) (oldB, newB build) {
	t.Helper()
	get := func(name string) string {
		v := os.Getenv(name)
		if v == "" {
			t.Fatalf("%s is not set: run the upgrade tests with `make test-upgrade` (UPGRADE_FROM names the previous build)", name)
		}
		return v
	}
	oldB = build{name: "old", bin: get(envOldBin), ref: get(envOldRef)}
	newB = build{name: "new", bin: get(envNewBin), ref: get(envNewRef)}
	for _, b := range []build{oldB, newB} {
		if st, err := os.Stat(b.bin); err != nil || st.IsDir() {
			t.Fatalf("the %s build %s is not a file: %v", b.name, b.bin, err)
		}
	}
	if oldB.ref == newB.ref {
		t.Fatalf("%s and %s are both %s: the upgrade needs two different builds", envOldRef, envNewRef, oldB.ref)
	}
	return oldB, newB
}

// nodeSpec is the node program's spec (node/main.go); a restart on either
// build reuses it.
type nodeSpec struct {
	ReplicaID       uint64
	RaftAddr        string
	HTTPAddr        string
	WALDir          string
	NodeHostDir     string
	CAFile          string
	CertFile        string
	KeyFile         string
	RTTMillisecond  uint64
	SnapshotEntries uint64
	Members         map[uint64]string
	Identities      map[uint64]string
	Encrypted       bool
	SealedKeyFile   string
	Passphrase      string
	// Isolated starts the host without a transport: the replica neither
	// sends to nor hears from a peer (the isolated spec).
	Isolated bool `json:",omitempty"`
}

// snapStatus is the node's GET /snap answer.
type snapStatus struct {
	Created      uint64
	Compacted    uint64
	Recovered    uint64
	SMRecoveries uint64
	Applied      uint64
}

// termStatus is a replica's GET /term answer: its view of the shard's
// leader and term.
type termStatus struct {
	Leader uint64
	Term   uint64
	Valid  bool
}

// replica is one replica; start runs it again, on either build, with the
// same spec.
type replica struct {
	id       int
	spec     nodeSpec
	specPath string
	logPath  string
	// isolatedSpecPath is spec with Isolated set: started on it, the
	// replica serves only what it recovered from its directories, and
	// nothing it does reaches a peer.
	isolatedSpecPath string
	// logStart is the replica log's size when the current process started;
	// its checkpoints are read from there.
	logStart int64
	proc     *proc
	build    build // the build of the current (or last) process
}

// proc is one replica process and how it ended.
type proc struct {
	cmd    *exec.Cmd
	exited chan struct{}
	// ended is set before the harness signals the process (SIGKILL, SIGTERM,
	// or the test context's cancel); only an exit the harness caused is
	// expected.
	ended atomic.Bool
	err   error
	// udp watches the UDP sockets of a process started isolated for its
	// whole life (watchUDP); nil for one started with its transport.
	udp *udpWatch
}

func startProc(cmd *exec.Cmd, logFile *os.File) (*proc, error) {
	p := &proc{cmd: cmd, exited: make(chan struct{})}
	cmd.Cancel = func() error {
		p.ended.Store(true)
		return cmd.Process.Kill()
	}
	if err := cmd.Start(); err != nil {
		return nil, err
	}
	go func() {
		p.err = cmd.Wait()
		if logFile != nil {
			logFile.Close()
		}
		close(p.exited)
	}()
	return p, nil
}

// signal sends sig and waits up to wait for the process to be gone.
func (p *proc) signal(sig syscall.Signal, wait time.Duration) error {
	select {
	case <-p.exited:
		return p.exitFault()
	default:
	}
	p.ended.Store(true)
	if err := p.cmd.Process.Signal(sig); err != nil && !errors.Is(err, os.ErrProcessDone) {
		return fmt.Errorf("%v: %w", sig, err)
	}
	select {
	case <-p.exited:
		return p.exitFault()
	case <-time.After(wait):
		return fmt.Errorf("still running %v after %v", wait, sig)
	}
}

// exitFault is nil while the process runs, after a SIGKILL the harness sent,
// and after a clean exit the harness asked for (SIGTERM); any other exit is a
// fault.
func (p *proc) exitFault() error {
	select {
	case <-p.exited:
	default:
		return nil
	}
	if p.ended.Load() {
		if p.err == nil {
			return nil
		}
		var ee *exec.ExitError
		if errors.As(p.err, &ee) {
			if ws, ok := ee.Sys().(syscall.WaitStatus); ok && ws.Signaled() && ws.Signal() == syscall.SIGKILL {
				return nil
			}
		}
	}
	if p.err == nil {
		return errors.New("exited unexpectedly: exit status 0")
	}
	return fmt.Errorf("exited unexpectedly: %w", p.err)
}

// harness owns the replica processes and the clients.
type harness struct {
	t      *testing.T
	reps   [replicas]*replica
	http   *http.Client
	acks   *ackLog
	stop   atomic.Bool
	wg     sync.WaitGroup
	puts   atomic.Int64
	reads  atomic.Int64
	seq    atomic.Int64
	failMu sync.Mutex
	// clientErr is the first violation a client goroutine saw.
	clientErr error
}

func (h *harness) fatalf(format string, args ...any) {
	h.t.Helper()
	for _, r := range h.reps {
		if r != nil {
			h.t.Logf("replica %d log tail (%s):\n%s", r.id+1, r.logPath, logTail(r.logPath, 30))
		}
	}
	h.t.Fatalf(format, args...)
}

func (h *harness) clientFail(err error) {
	h.failMu.Lock()
	defer h.failMu.Unlock()
	if h.clientErr == nil {
		h.clientErr = err
	}
}

// checkClients fails on a client violation or on a replica exit the harness
// did not cause.
func (h *harness) checkClients() {
	h.t.Helper()
	h.failMu.Lock()
	err := h.clientErr
	h.failMu.Unlock()
	if err != nil {
		h.fatalf("%v", err)
	}
	for _, r := range h.reps {
		if r.proc == nil {
			continue
		}
		if err := r.proc.exitFault(); err != nil {
			h.fatalf("replica %d (%s build) %v", r.id+1, r.build.name, err)
		}
	}
}

// newHarness writes three replica specs over fresh directories, with mTLS and,
// when encrypted, a barrier per replica; no process is started.
func newHarness(t *testing.T, encrypted bool) *harness {
	t.Helper()
	h := &harness{t: t, http: &http.Client{Timeout: 10 * time.Second}}
	dir := t.TempDir()
	ca := testpki.NewCA(t)
	members, idents := map[uint64]string{}, map[uint64]string{}
	files := make([]testpki.Files, replicas)
	for i := range replicas {
		files[i] = ca.LeafFiles(t, dir)
		members[uint64(i+1)] = netport.MustReserveUDP(t.Fatalf)
		idents[uint64(i+1)] = probeIdentity(t, files[i])
	}
	for i := range replicas {
		rdir := filepath.Join(dir, fmt.Sprintf("replica-%d", i+1))
		r := &replica{
			id: i,
			spec: nodeSpec{
				ReplicaID:       uint64(i + 1),
				RaftAddr:        members[uint64(i+1)],
				HTTPAddr:        netport.MustReserveTCP(t.Fatalf),
				WALDir:          filepath.Join(rdir, "wal"),
				NodeHostDir:     filepath.Join(rdir, "nodehost"),
				CAFile:          files[i].CAFile,
				CertFile:        files[i].CertFile,
				KeyFile:         files[i].KeyFile,
				RTTMillisecond:  rttMillisecond,
				SnapshotEntries: snapshotEntries,
				Members:         members,
				Identities:      idents,
				Encrypted:       encrypted,
				SealedKeyFile:   filepath.Join(dir, fmt.Sprintf("replica-%d.sealed", i+1)),
				Passphrase:      fmt.Sprintf("upgrade-passphrase-%d", i+1),
			},
			specPath: filepath.Join(dir, fmt.Sprintf("replica-%d.json", i+1)),
			logPath:  filepath.Join(dir, fmt.Sprintf("replica-%d.log", i+1)),
		}
		r.isolatedSpecPath = strings.TrimSuffix(r.specPath, ".json") + "-isolated.json"
		isolated := r.spec
		isolated.Isolated = true
		for path, sp := range map[string]nodeSpec{r.specPath: r.spec, r.isolatedSpecPath: isolated} {
			b, err := json.Marshal(sp)
			if err != nil {
				t.Fatalf("encode spec: %v", err)
			}
			if err := os.WriteFile(path, b, 0o600); err != nil {
				t.Fatalf("write spec: %v", err)
			}
		}
		h.reps[i] = r
	}
	acks, err := openAckLog(filepath.Join(dir, "acks"))
	if err != nil {
		t.Fatalf("open ack log: %v", err)
	}
	h.acks = acks
	t.Cleanup(func() { _ = acks.close() })
	t.Cleanup(func() {
		h.stop.Store(true)
		h.wg.Wait()
		// The test context's cancel has SIGKILLed every replica still up;
		// any fault left is an exit the harness did not cause.
		for _, r := range h.reps {
			if r.proc == nil {
				continue
			}
			if err := r.proc.signal(syscall.SIGKILL, stopWait); err != nil {
				t.Errorf("replica %d (%s build) %v\nlog tail (%s):\n%s", r.id+1, r.build.name, err, r.logPath, logTail(r.logPath, 30))
			}
		}
	})
	return h
}

// probeIdentity is the node identity a Host with these mTLS files has.
func probeIdentity(t *testing.T, files testpki.Files) string {
	t.Helper()
	var m config.MTLSConfig
	for _, f := range []struct {
		path string
		dst  *[]byte
	}{{files.CAFile, &m.CACert}, {files.CertFile, &m.Cert}, {files.KeyFile, &m.Key}} {
		b, err := os.ReadFile(f.path)
		if err != nil {
			t.Fatalf("read %s: %v", f.path, err)
		}
		*f.dst = b
	}
	h, err := quicraft.NewHost(config.HostConfig{
		WALDir:          t.TempDir(),
		NodeHostDir:     t.TempDir(),
		RaftAddress:     "127.0.0.1:0",
		ListenAddress:   "127.0.0.1:0",
		RTTMillisecond:  rttMillisecond,
		DeploymentID:    1,
		NoSyncWAL:       true,
		TransportConfig: config.TransportConfig{MTLSConfig: &m},
	}, quicraft.WithoutEncryption())
	if err != nil {
		t.Fatalf("identity probe host: %v", err)
	}
	defer h.Close()
	return h.NodeIdentity()
}

// start runs replica r on build b; the caller waits for it to serve.
func (h *harness) start(r *replica, b build) {
	h.t.Helper()
	h.startSpec(r, b, r.specPath, "", "")
}

// startIsolated starts r on build b on its isolated spec: its host has no
// transport, so it neither sends to nor hears from a peer.
func (h *harness) startIsolated(r *replica, b build) {
	h.t.Helper()
	h.startSpec(r, b, r.isolatedSpecPath, ", isolated from its peers", "")
}

// startIsolatedHeld starts r on build b on its isolated spec, held at
// checkpoint hold: the process blocks there until the harness kills it
// (killAtCheckpoint).
func (h *harness) startIsolatedHeld(r *replica, b build, hold string) {
	h.t.Helper()
	h.startSpec(r, b, r.isolatedSpecPath, ", isolated from its peers, held at checkpoint "+hold, hold)
}

// startSpec starts r's node program of build b, handing it the spec at
// specPath on stdin; a non-empty hold names the checkpoint the process
// blocks at (holdEnv).
func (h *harness) startSpec(r *replica, b build, specPath, how, hold string) {
	h.t.Helper()
	logFile, err := os.OpenFile(r.logPath, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o600)
	if err != nil {
		h.t.Fatalf("open replica log: %v", err)
	}
	st, err := logFile.Stat()
	if err != nil {
		logFile.Close()
		h.t.Fatalf("stat replica log: %v", err)
	}
	spec, err := os.ReadFile(specPath)
	if err != nil {
		logFile.Close()
		h.t.Fatalf("read replica spec: %v", err)
	}
	fmt.Fprintf(logFile, "=== harness: start on the %s build (%s)%s\n", b.name, b.ref, how)
	cmd := exec.CommandContext(h.t.Context(), b.bin)
	cmd.Stdin = bytes.NewReader(spec)
	cmd.Env = append(os.Environ(), holdEnv+"="+hold)
	cmd.Stdout, cmd.Stderr = logFile, logFile
	p, err := startProc(cmd, logFile)
	if err != nil {
		logFile.Close()
		h.t.Fatalf("start replica %d: %v", r.id+1, err)
	}
	if specPath == r.isolatedSpecPath {
		p.udp = watchUDP(h.t.Context(), cmd.Process.Pid, p.exited, udpSockets)
	}
	r.proc, r.build, r.logStart = p, b, st.Size()
}

// holdEnv is the node program's variable naming the checkpoint at which it
// blocks until killed (test/upgrade/node).
const holdEnv = "UPGRADE_NODE_HOLD"

// waitLog waits until r's current process logs line.
func (h *harness) waitLog(r *replica, line, what string) {
	h.t.Helper()
	want := []byte(line)
	deadline := time.Now().Add(serveWait)
	for {
		if b, err := os.ReadFile(r.logPath); err == nil && int64(len(b)) >= r.logStart &&
			bytes.Contains(b[r.logStart:], want) {
			return
		}
		select {
		case <-r.proc.exited:
			h.fatalf("replica %d (%s build) exited before %s: %v", r.id+1, r.build.name, what, r.proc.err)
		default:
		}
		if time.Now().After(deadline) {
			h.fatalf("replica %d (%s build) reached no %s within %v", r.id+1, r.build.name, what, serveWait)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// killAtCheckpoint SIGKILLs r, started held at checkpoint name
// (startIsolatedHeld), once it reports that it holds there, and requires
// that the SIGKILL is what ended it and that it logged no later checkpoint:
// the kill lands at that step, not after it (#1537).
func (h *harness) killAtCheckpoint(r *replica, name string) {
	h.t.Helper()
	h.waitLog(r, "upgrade node: holding at "+name+" until killed\n", "the hold at checkpoint "+name)
	// Held there, its shard keeps running: after several of its election
	// timeouts it must own no UDP socket, as the restart after it must
	// (assertIsolated), or a campaign of this process could reach a peer
	// (#1537).
	time.Sleep(isolationWait)
	h.assertNoUDPSockets(r, "held at checkpoint "+name)
	h.kill(r)
	var ee *exec.ExitError
	if !errors.As(r.proc.err, &ee) {
		h.fatalf("replica %d (%s build) killed at checkpoint %s: exit %v, want SIGKILL", r.id+1, r.build.name, name, r.proc.err)
	}
	if ws, ok := ee.Sys().(syscall.WaitStatus); !ok || !ws.Signaled() || ws.Signal() != syscall.SIGKILL {
		h.fatalf("replica %d (%s build) killed at checkpoint %s: %v, want SIGKILL", r.id+1, r.build.name, name, r.proc.err)
	}
	b, err := os.ReadFile(r.logPath)
	if err != nil || int64(len(b)) < r.logStart {
		h.fatalf("read replica %d's log: %v", r.id+1, err)
	}
	if err := checkpointKillLog(b[r.logStart:], name); err != nil {
		h.fatalf("replica %d (%s build) killed at checkpoint %s: %v", r.id+1, r.build.name, name, err)
	}
}

// checkpointKillLog checks the log of a replica killed while held at
// checkpoint name: it reached the checkpoint and its hold, and logged neither
// passage beyond the hold nor a later checkpoint before the SIGKILL (#1537).
func checkpointKillLog(log []byte, name string) error {
	mark := []byte("upgrade node: checkpoint " + name + "\n")
	i := bytes.Index(log, mark)
	if i < 0 {
		return fmt.Errorf("no checkpoint %s in the log", name)
	}
	rest := log[i+len(mark):]
	hold := []byte("upgrade node: holding at " + name + " until killed\n")
	j := bytes.Index(rest, hold)
	if j < 0 {
		return fmt.Errorf("no hold at checkpoint %s after it in the log", name)
	}
	if bytes.Contains(rest[j+len(hold):], []byte("upgrade node: past checkpoint ")) {
		return fmt.Errorf("the hold at %s returned before the SIGKILL: the log has passage beyond it", name)
	}
	if bytes.Contains(rest, []byte("upgrade node: checkpoint ")) {
		return fmt.Errorf("a later checkpoint was logged after %s before the SIGKILL", name)
	}
	return nil
}

// TestCheckpointKillLog: a log held at the checkpoint passes; one with the
// past-checkpoint line after the hold, a later checkpoint, or no hold fails.
func TestCheckpointKillLog(t *testing.T) {
	const (
		cp   = "upgrade node: checkpoint shard-started\n"
		hold = "upgrade node: holding at shard-started until killed\n"
		past = "upgrade node: past checkpoint shard-started\n"
	)
	for _, tc := range []struct {
		name, log string
		pass      bool
	}{
		{"held", "upgrade node: checkpoint host-open\n" + cp + "noise\n" + hold, true},
		{"past the hold", cp + hold + past, false},
		{"past the hold, then more", cp + hold + past + "upgrade node: serving\n", false},
		{"later checkpoint", cp + hold + "upgrade node: checkpoint later\n", false},
		{"no hold", cp, false},
		{"no checkpoint", hold, false},
	} {
		err := checkpointKillLog([]byte(tc.log), "shard-started")
		if (err == nil) != tc.pass {
			t.Errorf("%s: checkpointKillLog = %v, want pass %v", tc.name, err, tc.pass)
		}
	}
}

// local reads k from r's own state machine (GET /local), with no leader.
func (h *harness) local(r *replica, k string) (string, bool, error) {
	code, b, err := h.do(http.MethodGet, r, "/local", url.Values{"k": {k}})
	if err != nil {
		return "", false, err
	}
	switch code {
	case http.StatusOK:
		return string(b), true, nil
	case http.StatusNotFound:
		return "", false, nil
	default:
		return "", false, fmt.Errorf("local read of %s on replica %d: %d: %s", k, r.id+1, code, strings.TrimSpace(string(b)))
	}
}

// waitLocal waits until r's own state machine holds k=v. On an isolated
// replica that is a write it recovered from its own directories.
func (h *harness) waitLocal(r *replica, k, v, what string) {
	h.t.Helper()
	deadline := time.Now().Add(serveWait)
	var (
		got   string
		found bool
		err   error
	)
	for {
		select {
		case <-r.proc.exited:
			h.fatalf("%s: replica %d (%s build) exited: %v", what, r.id+1, r.build.name, r.proc.err)
		default:
		}
		got, found, err = h.local(r, k)
		if err == nil && found && got == v {
			return
		}
		if time.Now().After(deadline) {
			h.fatalf("%s: replica %d (%s build) holds (%q, found=%v, err=%v) for %s after %v, want %q recovered from its own directories",
				what, r.id+1, r.build.name, got, found, err, k, serveWait, v)
		}
		time.Sleep(50 * time.Millisecond)
	}
}

// holdRaftAddr binds r's raft address (QUIC, UDP) in the harness while r
// runs isolated, so the transport boundary r would listen on is the
// harness's: a peer's packet for r lands here, never in r, and the bind fails
// if anything, r included, already holds the address.
func (h *harness) holdRaftAddr(r *replica, what string) net.PacketConn {
	h.t.Helper()
	pc, err := (&net.ListenConfig{}).ListenPacket(h.t.Context(), "udp", r.spec.RaftAddr)
	if err != nil {
		h.fatalf("%s: bind replica %d's raft address %s before its isolated start: %v", what, r.id+1, r.spec.RaftAddr, err)
	}
	// A fatal error before assertIsolated runs must not leave the address
	// bound until the process exits; closing it twice is harmless.
	h.t.Cleanup(func() { _ = pc.Close() })
	return pc
}

// assertIsolated checks, at the transport boundary, that the isolated
// replica r reached none of its peers and heard from none of them: after
// isolationWait, several of r's election timeouts, the harness still holds
// r's raft address (held, from holdRaftAddr), so nothing r runs listens
// there, and r's process owns no UDP socket at all and owned none in any
// inventory since it started, taken less than an election timeout apart (its
// UDP watch), so it has had no QUIC endpoint to send or receive on (#1537). Those checks are what covers a campaign of
// r: with no socket and its address held, no vote request of r leaves its
// process. A peer's term is not asserted unchanged: the two
// connected peers may elect between themselves while r runs isolated, which
// moves their term without r reaching either. What is asserted is the one
// campaign the harness can attribute to r: no peer names r as its leader,
// which it could only do had r's campaign reached it. terms (peerTerms, taken
// before r's isolated start) is reported beside it. It also checks that r
// does not hold k, which the peers committed while r was stopped. It closes
// held.
func (h *harness) assertIsolated(r *replica, k string, held net.PacketConn, terms map[int]uint64, what string) {
	h.t.Helper()
	defer held.Close()
	time.Sleep(isolationWait)
	select {
	case <-r.proc.exited:
		h.fatalf("%s: isolated replica %d exited: %v", what, r.id+1, r.proc.err)
	default:
	}
	if got := held.LocalAddr().String(); got != r.spec.RaftAddr {
		h.fatalf("%s: the harness holds %s, not replica %d's raft address %s", what, got, r.id+1, r.spec.RaftAddr)
	}
	h.assertNoUDPSockets(r, what)
	for _, p := range h.reps {
		if p == r {
			continue
		}
		was, ok := terms[p.id]
		if !ok {
			h.fatalf("%s: no term of replica %d recorded before replica %d's isolated start", what, p.id+1, r.id+1)
		}
		now, err := h.status(p)
		if err != nil {
			h.fatalf("%s: term of replica %d: %v", what, p.id+1, err)
		}
		if now.Valid && now.Leader == r.spec.ReplicaID {
			h.fatalf("%s: the isolated replica reached a peer: replica %d names replica %d as its leader at term %d (term %d before the isolated start)", what, p.id+1, r.id+1, now.Term, was)
		}
	}
	got, found, err := h.local(r, k)
	if err != nil {
		h.fatalf("%s: local read of %s on isolated replica %d: %v", what, k, r.id+1, err)
	}
	if found {
		h.fatalf("%s: isolated replica %d holds %s=%q, written while it was stopped: a peer reached it", what, r.id+1, k, got)
	}
}

// assertNoUDPSockets checks that r's running process owns no UDP socket,
// once the detector passes its positive control, and that its UDP watch saw
// none since the process started, so it has had no QUIC endpoint to send or
// receive on during the whole isolated window (#1537).
func (h *harness) assertNoUDPSockets(r *replica, what string) {
	h.t.Helper()
	select {
	case <-r.proc.exited:
		h.fatalf("%s: isolated replica %d exited: %v", what, r.id+1, r.proc.err)
	default:
	}
	if err := udpDetectorControl(h.t.Context()); err != nil {
		h.fatalf("%s: the UDP socket detector fails its positive control: %v", what, err)
	}
	socks, err := udpSockets(h.t.Context(), r.proc.cmd.Process.Pid)
	if err != nil {
		h.fatalf("%s: list isolated replica %d's UDP sockets: %v", what, r.id+1, err)
	}
	if len(socks) > 0 {
		h.fatalf("%s: isolated replica %d owns UDP sockets %v: it has a transport endpoint a peer could reach", what, r.id+1, socks)
	}
	// The inventory above is one instant; the watch covers the whole
	// isolated window since the process started, so a transport that
	// campaigned and closed before that instant is caught too.
	if r.proc.udp == nil {
		h.fatalf("%s: isolated replica %d was started without a UDP watch", what, r.id+1)
	}
	if err := r.proc.udp.fault(time.Now()); err != nil {
		h.fatalf("%s: isolated replica %d, since it started: %v", what, r.id+1, err)
	}
}

// udpSockets returns the local addresses of the UDP sockets process pid
// holds open. On Linux they are as /proc/net/udp{,6} prints them: its socket
// descriptors in /proc/<pid>/fd matched by inode against the host's UDP
// socket tables. Elsewhere (macOS, the BSDs: the release gate on a
// developer's host) lsof lists them (lsofUDPSockets).
func udpSockets(ctx context.Context, pid int) ([]string, error) {
	if runtime.GOOS != "linux" {
		return lsofUDPSockets(ctx, pid)
	}
	fdDir := fmt.Sprintf("/proc/%d/fd", pid)
	fds, err := os.ReadDir(fdDir)
	if err != nil {
		return nil, err
	}
	names := make([]string, 0, len(fds))
	for _, fd := range fds {
		names = append(names, fd.Name())
	}
	inodes, err := socketInodes(fdDir, names, os.Readlink)
	if err != nil {
		return nil, err
	}
	var socks []string
	for _, table := range []string{"/proc/net/udp", "/proc/net/udp6"} {
		raw, err := os.ReadFile(table)
		if err != nil {
			return nil, err
		}
		lines := strings.Split(strings.TrimSpace(string(raw)), "\n")
		for _, line := range lines[1:] {
			// sl local_address rem_address st tx_queue:rx_queue tr:tm->when
			// retrnsmt uid timeout inode ...
			f := strings.Fields(line)
			if len(f) > 9 && inodes[f[9]] {
				socks = append(socks, f[1])
			}
		}
	}
	return socks, nil
}

// lsofUDPSockets is udpSockets off Linux: lsof lists process pid's UDP
// sockets (-a -p pid -i UDP), numeric (-n -P), one name field each (-F n),
// whose local address is the part before any "->". lsof exits 1 with no
// output when the process has none; any other failure is returned, so the
// isolation check fails rather than passing on sockets it could not see.
func lsofUDPSockets(ctx context.Context, pid int) ([]string, error) {
	var stdout, stderr bytes.Buffer
	cmd := exec.CommandContext(ctx, "lsof", "-n", "-P", "-a", "-p", strconv.Itoa(pid), "-i", "UDP", "-F", "n")
	cmd.Stdout, cmd.Stderr = &stdout, &stderr
	err := cmd.Run()
	var ee *exec.ExitError
	if errors.As(err, &ee) && ee.ExitCode() == 1 && stdout.Len() == 0 && stderr.Len() == 0 {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("lsof -p %d: %w: %s", pid, err, strings.TrimSpace(stderr.String()))
	}
	var socks []string
	for line := range strings.Lines(stdout.String()) {
		if name, ok := strings.CutPrefix(strings.TrimSpace(line), "n"); ok {
			local, _, _ := strings.Cut(name, "->")
			socks = append(socks, local)
		}
	}
	return socks, nil
}

// udpInventoryName is how udpSockets lists the loopback UDP socket bound at
// addr: /proc/net/udp's local_address column, hex IPv4 in host order and hex
// port; off Linux, lsof's numeric address:port.
func udpInventoryName(addr *net.UDPAddr) string {
	if runtime.GOOS != "linux" {
		return addr.String()
	}
	return fmt.Sprintf("0100007F:%04X", addr.Port)
}

// udpDetectorControl is udpSockets's positive control: a UDP socket this
// process opens must be reported for this process, and gone once closed, so
// a detector that finds nothing (wrong /proc table, wrong inode column, an
// empty fd list) cannot pass the isolation check (#1537).
func udpDetectorControl(ctx context.Context) error {
	conn, err := (&net.ListenConfig{}).ListenPacket(ctx, "udp", "127.0.0.1:0")
	if err != nil {
		return fmt.Errorf("open the control socket: %w", err)
	}
	addr := conn.LocalAddr().(*net.UDPAddr)
	want := udpInventoryName(addr)
	has := func() (bool, error) {
		socks, err := udpSockets(ctx, os.Getpid())
		if err != nil {
			return false, err
		}
		return slices.Contains(socks, want), nil
	}
	seen, err := has()
	if cerr := conn.Close(); cerr != nil && err == nil {
		err = fmt.Errorf("close the control socket: %w", cerr)
	}
	if err != nil {
		return err
	}
	if !seen {
		return fmt.Errorf("the detector does not report the control socket %s (%s) this process holds", addr, want)
	}
	if seen, err = has(); err != nil {
		return err
	}
	if seen {
		return fmt.Errorf("the detector still reports the control socket %s (%s) after it was closed", addr, want)
	}
	return nil
}

// TestUDPDetectorControl: the detector sees a UDP socket this process opens
// and stops seeing it once closed.
func TestUDPDetectorControl(t *testing.T) {
	if err := udpDetectorControl(t.Context()); err != nil {
		t.Fatal(err)
	}
}

// udpWatchInterval is how often watchUDP reads a process's UDP sockets.
const udpWatchInterval = 10 * time.Millisecond

// udpWatchMaxGap is the longest a watched process may go without a completed
// inventory: one election timeout (the node program's 50 ticks). A transport
// that campaigns is open at least that long before its first vote request,
// so no campaign fits between two inventories closer than this.
const udpWatchMaxGap = 50 * rttMillisecond * time.Millisecond

// udpWatch is what the UDP inventories of one process found while it was
// watched.
type udpWatch struct {
	mu    sync.Mutex
	seen  []string // every UDP socket any inventory listed
	scans int      // completed inventories
	err   error    // the first inventory that failed while the process ran
	// last is when the newest completed inventory began (the watch's start
	// before the first), and gap the longest time from one such instant to
	// the end of the inventory after it.
	last time.Time
	gap  time.Duration
}

// watchUDP lists pid's UDP sockets with list (udpSockets) every
// udpWatchInterval from now until exited is closed, so a transport endpoint
// that opens and closes between two checks of the isolated window (a
// campaign, then a close before the end-of-window inventory) is still seen
// (#1537).
func watchUDP(ctx context.Context, pid int, exited <-chan struct{}, list func(context.Context, int) ([]string, error)) *udpWatch {
	w := &udpWatch{last: time.Now()}
	go func() {
		tick := time.NewTicker(udpWatchInterval)
		defer tick.Stop()
		for {
			began := time.Now()
			socks, err := list(ctx, pid)
			select {
			case <-exited:
				// The process went away under this inventory: its error, if
				// any, says nothing about the sockets it owned.
				return
			default:
			}
			w.record(began, time.Now(), socks, err)
			select {
			case <-exited:
				return
			case <-tick.C:
			}
		}
	}()
	return w
}

// record adds one inventory, taken from began to ended.
func (w *udpWatch) record(began, ended time.Time, socks []string, err error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if err != nil {
		if w.err == nil {
			w.err = err
		}
		return
	}
	w.scans++
	w.gap = max(w.gap, ended.Sub(w.last))
	w.last = began
	for _, s := range socks {
		if !slices.Contains(w.seen, s) {
			w.seen = append(w.seen, s)
		}
	}
}

// fault is nil when the watch shows that the process owned no UDP socket
// from its start until now. A socket seen is a fault, and so is a watch that
// could have missed one: no inventory completed, one that failed, or a time
// without one longer than udpWatchMaxGap.
func (w *udpWatch) fault(now time.Time) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if len(w.seen) > 0 {
		return fmt.Errorf("it owned UDP sockets %v: it had a transport endpoint a peer could reach", w.seen)
	}
	if w.err != nil {
		return fmt.Errorf("an inventory of its UDP sockets failed: %w", w.err)
	}
	if w.scans == 0 {
		return errors.New("no inventory of its UDP sockets completed")
	}
	if gap := max(w.gap, now.Sub(w.last)); gap > udpWatchMaxGap {
		return fmt.Errorf("its UDP sockets went unwatched for %v, over %v: a campaign could have been missed", gap, udpWatchMaxGap)
	}
	return nil
}

// waitScans waits until w has completed n more inventories, so at least n-1
// of them began after the call.
func waitScans(t *testing.T, w *udpWatch, n int) {
	t.Helper()
	scans := func() int {
		w.mu.Lock()
		defer w.mu.Unlock()
		return w.scans
	}
	want := scans() + n
	deadline := time.Now().Add(30 * time.Second)
	for scans() < want {
		if time.Now().After(deadline) {
			t.Fatalf("the watch completed %d inventories within 30s, want %d", scans(), want)
		}
		time.Sleep(time.Millisecond)
	}
}

// TestUDPWatchSeesShortLivedSocket: a UDP socket that opens and closes
// inside the watched window, as a transport that campaigned and closed
// before the end-of-window inventory would, is in what the watch saw,
// though the end-of-window inventory no longer lists it (#1537).
func TestUDPWatchSeesShortLivedSocket(t *testing.T) {
	exited := make(chan struct{})
	defer close(exited)
	w := watchUDP(t.Context(), os.Getpid(), exited, udpSockets)
	conn, err := (&net.ListenConfig{}).ListenPacket(t.Context(), "udp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("open the short-lived socket: %v", err)
	}
	defer conn.Close()
	want := udpInventoryName(conn.LocalAddr().(*net.UDPAddr))
	waitScans(t, w, 2)
	if err := conn.Close(); err != nil {
		t.Fatalf("close the short-lived socket: %v", err)
	}
	end, err := udpSockets(t.Context(), os.Getpid())
	if err != nil {
		t.Fatalf("end-of-window inventory: %v", err)
	}
	if slices.Contains(end, want) {
		t.Fatalf("the end-of-window inventory still lists the closed socket %s: %v", want, end)
	}
	if err := w.fault(time.Now()); err == nil || !strings.Contains(err.Error(), want) {
		t.Fatalf("the watch over the window reports %v, not the socket %s that opened and closed inside it", err, want)
	}
}

// TestUDPWatchFault: a watch passes only when its inventories cover the
// window and list no socket. A socket seen once, a failed inventory (even
// with later ones that succeed), no inventory at all, and a time without one
// longer than udpWatchMaxGap, between two or since the last, each fail.
func TestUDPWatchFault(t *testing.T) {
	type inventory struct {
		at    time.Duration // from the watch's start; each takes no time
		socks []string
		err   error
	}
	errList := errors.New("fd table unreadable")
	const step = udpWatchMaxGap / 2
	for _, tc := range []struct {
		name string
		invs []inventory
		now  time.Duration
		want string // in the fault; empty for none
	}{
		{"covered, no socket", []inventory{{at: 0}, {at: step}, {at: 2 * step}}, 3 * step, ""},
		{"socket seen once", []inventory{{at: 0}, {at: step, socks: []string{"0100007F:1234"}}, {at: 2 * step}}, 3 * step, "0100007F:1234"},
		{"failed inventory", []inventory{{at: 0}, {at: step, err: errList}, {at: 2 * step}}, 3 * step, errList.Error()},
		{"no inventory", nil, 0, "no inventory"},
		{"late first inventory", []inventory{{at: 3 * step}}, 3 * step, "unwatched"},
		{"gap between inventories", []inventory{{at: 0}, {at: 3 * step}}, 3 * step, "unwatched"},
		{"gap since the last", []inventory{{at: 0}}, 3 * step, "unwatched"},
	} {
		start := time.Now()
		w := &udpWatch{last: start}
		for _, inv := range tc.invs {
			w.record(start.Add(inv.at), start.Add(inv.at), inv.socks, inv.err)
		}
		err := w.fault(start.Add(tc.now))
		if tc.want == "" {
			if err != nil {
				t.Errorf("%s: fault = %v, want none", tc.name, err)
			}
			continue
		}
		if err == nil || !strings.Contains(err.Error(), tc.want) {
			t.Errorf("%s: fault = %v, want one naming %q", tc.name, err, tc.want)
		}
	}
}

// TestUDPWatchListErrors: an inventory that fails while the process runs is
// a fault of the watch; one that fails because the process has exited is not.
func TestUDPWatchListErrors(t *testing.T) {
	errList := errors.New("fd table unreadable")

	t.Run("running", func(t *testing.T) {
		exited := make(chan struct{})
		defer close(exited)
		calls := make(chan struct{}, 2)
		w := watchUDP(t.Context(), 0, exited, func(context.Context, int) ([]string, error) {
			select {
			case calls <- struct{}{}:
			default:
			}
			return nil, errList
		})
		<-calls
		<-calls // the first inventory is recorded before the second begins
		if err := w.fault(time.Now()); !errors.Is(err, errList) {
			t.Errorf("fault = %v, want %v", err, errList)
		}
	})
	t.Run("exited", func(t *testing.T) {
		exited := make(chan struct{})
		n := 0
		w := watchUDP(t.Context(), 0, exited, func(context.Context, int) ([]string, error) {
			if n++; n == 1 {
				return nil, nil
			}
			close(exited) // the process exits under this inventory
			return nil, errList
		})
		<-exited
		time.Sleep(5 * udpWatchInterval) // time to record it, were it recorded
		if err := w.fault(time.Now()); errors.Is(err, errList) {
			t.Errorf("fault = %v, want the inventory not counted", err)
		}
	})
}

// socketInodes returns the inodes of the sockets among the descriptors
// names in fdDir, read with readlink. A descriptor closed since the listing
// (fs.ErrNotExist) is skipped; any other error is returned, so the isolation
// check fails rather than passing on a socket it could not see (#1537).
func socketInodes(fdDir string, names []string, readlink func(string) (string, error)) (map[string]bool, error) {
	inodes := make(map[string]bool)
	for _, name := range names {
		link, err := readlink(filepath.Join(fdDir, name))
		if errors.Is(err, fs.ErrNotExist) {
			continue // closed since the listing
		}
		if err != nil {
			return nil, err
		}
		if ino, ok := strings.CutPrefix(link, "socket:["); ok {
			inodes[strings.TrimSuffix(ino, "]")] = true
		}
	}
	return inodes, nil
}

// TestSocketInodesFailsOnReadlinkError: only a descriptor closed since the
// listing is skipped; any other readlink error fails the isolation check
// instead of hiding a socket from it (#1537).
func TestSocketInodesFailsOnReadlinkError(t *testing.T) {
	links := map[string]string{"3": "socket:[42]", "4": "/dev/null"}
	errs := map[string]error{"5": fs.ErrNotExist, "6": &fs.PathError{Op: "readlink", Path: "6", Err: syscall.ENOENT}}
	readlink := func(p string) (string, error) {
		n := filepath.Base(p)
		if err, ok := errs[n]; ok {
			return "", err
		}
		return links[n], nil
	}
	got, err := socketInodes("/proc/1/fd", []string{"3", "4", "5", "6"}, readlink)
	if err != nil {
		t.Fatalf("socketInodes skipping closed descriptors: %v", err)
	}
	if len(got) != 1 || !got["42"] {
		t.Fatalf("socketInodes = %v, want only inode 42", got)
	}
	errs["7"] = &fs.PathError{Op: "readlink", Path: "7", Err: syscall.EACCES}
	if _, err := socketInodes("/proc/1/fd", []string{"3", "7"}, readlink); !errors.Is(err, syscall.EACCES) {
		t.Fatalf("socketInodes on a permission error: %v, want EACCES", err)
	}
}

// kill SIGKILLs replica r and waits for it to be gone.
func (h *harness) kill(r *replica) {
	h.t.Helper()
	if err := r.proc.signal(syscall.SIGKILL, stopWait); err != nil {
		h.fatalf("SIGKILL replica %d (%s build): %v", r.id+1, r.build.name, err)
	}
}

// shutdown stops replica r with SIGTERM (Host.Close) and requires a clean
// exit.
func (h *harness) shutdown(r *replica) {
	h.t.Helper()
	if err := r.proc.signal(syscall.SIGTERM, stopWait); err != nil {
		h.fatalf("stop replica %d (%s build): %v", r.id+1, r.build.name, err)
	}
	if r.proc.err != nil {
		h.fatalf("stop replica %d (%s build): exit %v, want a clean exit", r.id+1, r.build.name, r.proc.err)
	}
}

func (h *harness) do(method string, r *replica, path string, q url.Values) (int, []byte, error) {
	u := "http://" + r.spec.HTTPAddr + path
	if q != nil {
		u += "?" + q.Encode()
	}
	req, err := http.NewRequestWithContext(h.t.Context(), method, u, nil)
	if err != nil {
		return 0, nil, err
	}
	resp, err := h.http.Do(req)
	if err != nil {
		return 0, nil, err
	}
	defer resp.Body.Close()
	b, err := io.ReadAll(resp.Body)
	return resp.StatusCode, b, err
}

// put asks replica r to commit put(k, v); nil means acknowledged.
func (h *harness) put(r *replica, k, v string) error {
	code, b, err := h.do(http.MethodPost, r, "/put", url.Values{"k": {k}, "v": {v}})
	if err != nil {
		return err
	}
	if code != http.StatusOK {
		return fmt.Errorf("put %s on replica %d: %d: %s", k, r.id+1, code, strings.TrimSpace(string(b)))
	}
	return nil
}

// get is a linearizable read of k on replica r; an error means unanswered.
func (h *harness) get(r *replica, k string) (string, bool, error) {
	code, b, err := h.do(http.MethodGet, r, "/get", url.Values{"k": {k}})
	if err != nil {
		return "", false, err
	}
	switch code {
	case http.StatusOK:
		return string(b), true, nil
	case http.StatusNotFound:
		return "", false, nil
	default:
		return "", false, fmt.Errorf("get %s on replica %d: %d: %s", k, r.id+1, code, strings.TrimSpace(string(b)))
	}
}

// all is a linearizable read of replica r's whole state.
func (h *harness) all(r *replica) (map[string]string, error) {
	code, b, err := h.do(http.MethodGet, r, "/all", nil)
	if err != nil {
		return nil, err
	}
	if code != http.StatusOK {
		return nil, fmt.Errorf("all on replica %d: %d: %s", r.id+1, code, strings.TrimSpace(string(b)))
	}
	state := map[string]string{}
	if err := json.Unmarshal(b, &state); err != nil {
		h.fatalf("all on replica %d: decode a 200 answer: %v", r.id+1, err)
	}
	return state, nil
}

func (h *harness) snap(r *replica) (snapStatus, error) {
	var s snapStatus
	code, b, err := h.do(http.MethodGet, r, "/snap", nil)
	if err != nil {
		return s, err
	}
	if code != http.StatusOK {
		return s, fmt.Errorf("snap on replica %d: %d: %s", r.id+1, code, strings.TrimSpace(string(b)))
	}
	return s, json.Unmarshal(b, &s)
}

// term asks replica r for its view of the shard's term.
func (h *harness) term(r *replica) (uint64, error) {
	s, err := h.status(r)
	return s.Term, err
}

// status asks replica r for its view of the shard's leader and term.
func (h *harness) status(r *replica) (termStatus, error) {
	var s termStatus
	code, b, err := h.do(http.MethodGet, r, "/term", nil)
	if err != nil {
		return s, err
	}
	if code != http.StatusOK {
		return s, fmt.Errorf("term on replica %d: %d: %s", r.id+1, code, strings.TrimSpace(string(b)))
	}
	if err := json.Unmarshal(b, &s); err != nil {
		return termStatus{}, err
	}
	return s, nil
}

// peerTerms records the term of every replica but r, by replica id, before
// r's isolated start; assertIsolated reports it beside a peer that names r
// as its leader. A peer term that moves alone proves nothing about r: the
// connected peers may elect between themselves.
func (h *harness) peerTerms(r *replica, what string) map[int]uint64 {
	h.t.Helper()
	terms := make(map[int]uint64, len(h.reps)-1)
	for _, p := range h.reps {
		if p == r {
			continue
		}
		t, err := h.term(p)
		if err != nil {
			h.fatalf("%s: term of replica %d: %v", what, p.id+1, err)
		}
		terms[p.id] = t
	}
	return terms
}

// waitSnap waits until replica r's snapshot record satisfies ok.
func (h *harness) waitSnap(r *replica, want string, ok func(snapStatus) bool) snapStatus {
	h.t.Helper()
	deadline := time.Now().Add(snapWait)
	var s snapStatus
	var err error
	for {
		h.checkClients()
		if s, err = h.snap(r); err == nil && ok(s) {
			return s
		}
		if time.Now().After(deadline) {
			h.fatalf("replica %d (%s build): no %s within %v: record %+v, err %v", r.id+1, r.build.name, want, snapWait, s, err)
		}
		time.Sleep(50 * time.Millisecond)
	}
}

// waitServing waits until replica r answers a linearizable read, then checks
// it reports the commit of the build it was started on.
func (h *harness) waitServing(r *replica) {
	h.t.Helper()
	deadline := time.Now().Add(serveWait)
	var err error
	for {
		select {
		case <-r.proc.exited:
			h.fatalf("replica %d (%s build) exited before it served: %v", r.id+1, r.build.name, r.proc.err)
		default:
		}
		if _, _, err = h.get(r, "probe"); err == nil {
			break
		}
		if time.Now().After(deadline) {
			h.fatalf("replica %d (%s build) did not serve a linearizable read within %v: %v", r.id+1, r.build.name, serveWait, err)
		}
		time.Sleep(50 * time.Millisecond)
	}
	h.assertVersion(r)
}

// assertVersion checks replica r reports the commit its build was stamped
// with.
func (h *harness) assertVersion(r *replica) {
	h.t.Helper()
	code, b, err := h.do(http.MethodGet, r, "/version", nil)
	if err != nil || code != http.StatusOK {
		h.fatalf("replica %d: GET /version: %d %v", r.id+1, code, err)
	}
	if got := string(b); got != r.build.ref {
		h.fatalf("replica %d reports build %s, want the %s build %s", r.id+1, got, r.build.name, r.build.ref)
	}
	h.t.Logf("replica %d serves on the %s build, reporting %s", r.id+1, r.build.name, r.build.ref)
}

// startClients starts the writers and readers and waits for warmupAcks.
func (h *harness) startClients() {
	h.t.Helper()
	for w := range writers {
		h.wg.Add(1)
		go h.writer(w)
	}
	for n := range readers {
		h.wg.Add(1)
		go h.reader(n)
	}
	h.waitAcks(warmupAcks, "before the first restart")
}

// waitAcks waits until n more writes are acknowledged.
func (h *harness) waitAcks(n int64, what string) {
	h.t.Helper()
	target := h.puts.Load() + n
	deadline := time.Now().Add(serveWait)
	for h.puts.Load() < target {
		if time.Now().After(deadline) {
			h.fatalf("%d of %d writes acknowledged within %v %s", n-(target-h.puts.Load()), n, serveWait, what)
		}
		h.checkClients()
		time.Sleep(20 * time.Millisecond)
	}
}

// stopClients stops the writers and readers.
func (h *harness) stopClients() {
	h.stop.Store(true)
	h.wg.Wait()
	h.checkClients()
}

// writer proposes unique keys to random replicas, a down one included, and
// records each write durably before counting it as acknowledged.
func (h *harness) writer(w int) {
	defer h.wg.Done()
	rng := rand.New(rand.NewPCG(uint64(w), 1465))
	for seq := 0; !h.stop.Load(); seq++ {
		k, v := fmt.Sprintf("w%d-%d", w, seq), fmt.Sprintf("%016x", rng.Uint64())
		if err := h.put(h.reps[rng.IntN(replicas)], k, v); err != nil {
			time.Sleep(20 * time.Millisecond)
			continue
		}
		if err := h.acks.record(k, v); err != nil {
			h.clientFail(fmt.Errorf("ack log: %w", err))
			return
		}
		h.puts.Add(1)
	}
}

// reader reads acknowledged writes back through random replicas: a
// linearizable read that answers must return the acknowledged value.
func (h *harness) reader(n int) {
	defer h.wg.Done()
	rng := rand.New(rand.NewPCG(uint64(n), 2465))
	for !h.stop.Load() {
		k, want, ok := h.acks.pick(rng.IntN(1 << 30))
		if !ok {
			time.Sleep(10 * time.Millisecond)
			continue
		}
		r := h.reps[rng.IntN(replicas)]
		got, found, err := h.get(r, k)
		if err != nil {
			time.Sleep(20 * time.Millisecond)
			continue
		}
		if !found || got != want {
			h.clientFail(fmt.Errorf("linearizable read of %s on replica %d (%s build) returned (%q, found=%v) after the write of %q was acknowledged",
				k, r.id+1, r.build.name, got, found, want))
			return
		}
		h.reads.Add(1)
	}
}

// readAfterStep commits a fresh write through replica r and requires a
// linearizable read of it on every running replica to return it.
func (h *harness) readAfterStep(r *replica, step string) (k, v string) {
	h.t.Helper()
	k, v = fmt.Sprintf("step-%d", h.seq.Add(1)), strings.ReplaceAll(step, " ", "_")
	deadline := time.Now().Add(serveWait)
	for {
		err := h.put(r, k, v)
		if err == nil {
			break
		}
		if time.Now().After(deadline) {
			h.fatalf("%s: write through replica %d not acknowledged within %v: %v", step, r.id+1, serveWait, err)
		}
		time.Sleep(50 * time.Millisecond)
	}
	if err := h.acks.record(k, v); err != nil {
		h.fatalf("ack log: %v", err)
	}
	for _, o := range h.reps {
		if o.proc == nil || isDone(o.proc) {
			continue
		}
		for {
			got, found, err := h.get(o, k)
			if err == nil {
				if !found || got != v {
					h.fatalf("%s: linearizable read of %s on replica %d (%s build) returned (%q, found=%v) after its write was acknowledged",
						step, k, o.id+1, o.build.name, got, found)
				}
				break
			}
			if time.Now().After(deadline) {
				h.fatalf("%s: replica %d answered no linearizable read within %v: %v", step, o.id+1, serveWait, err)
			}
			time.Sleep(50 * time.Millisecond)
		}
	}
	return k, v
}

func isDone(p *proc) bool {
	select {
	case <-p.exited:
		return true
	default:
		return false
	}
}

// converge waits until every replica's linearizable state holds every
// acknowledged write, and fails naming the lost writes on a read that
// answers without one.
func (h *harness) converge(what string) int {
	h.t.Helper()
	acks, err := loadAcks(h.acks.path)
	if err != nil {
		h.fatalf("%s: read ack log: %v", what, err)
	}
	deadline := time.Now().Add(serveWait)
	for _, r := range h.reps {
		for {
			state, err := h.all(r)
			if err == nil {
				if m := missingAcks(acks, state); len(m) > 0 {
					if len(m) > 10 {
						m = append(m[:10], fmt.Sprintf("... %d more", len(m)-10))
					}
					h.fatalf("%s: replica %d (%s build) lost acknowledged writes (linearizable GET /all): %s",
						what, r.id+1, r.build.name, strings.Join(m, ", "))
				}
				break
			}
			if time.Now().After(deadline) {
				h.fatalf("%s: replica %d answered no linearizable read within %v: %v", what, r.id+1, serveWait, err)
			}
			time.Sleep(100 * time.Millisecond)
		}
	}
	h.checkClients()
	return len(acks)
}

// dirIDs identifies a replica's directories (path and inode), to prove a
// restart reused them rather than starting over.
func dirIDs(t *testing.T, r *replica) string {
	t.Helper()
	var ids []string
	for _, d := range []string{r.spec.WALDir, r.spec.NodeHostDir} {
		st, err := os.Stat(d)
		if err != nil {
			t.Fatalf("replica %d: stat %s: %v", r.id+1, d, err)
		}
		sys, ok := st.Sys().(*syscall.Stat_t)
		if !ok {
			t.Fatalf("replica %d: no inode for %s", r.id+1, d)
		}
		ids = append(ids, fmt.Sprintf("%s@%d", d, sys.Ino))
	}
	return strings.Join(ids, " ")
}

// ackLog is the writers' durable record of acknowledged writes: a write is
// appended and fsynced before it counts as acknowledged, and the checker
// reads its expectations back from the file.
type ackLog struct {
	mu    sync.Mutex
	f     *os.File
	path  string
	acked map[string]string
	order []string
}

func openAckLog(path string) (*ackLog, error) {
	f, err := os.OpenFile(path, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o600)
	if err != nil {
		return nil, err
	}
	return &ackLog{f: f, path: path, acked: map[string]string{}}, nil
}

func (l *ackLog) record(key, value string) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	if _, err := fmt.Fprintf(l.f, "ack %s %s\n", key, value); err != nil {
		return err
	}
	if err := l.f.Sync(); err != nil {
		return err
	}
	l.acked[key] = value
	l.order = append(l.order, key)
	return nil
}

func (l *ackLog) pick(i int) (string, string, bool) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if len(l.order) == 0 {
		return "", "", false
	}
	k := l.order[i%len(l.order)]
	return k, l.acked[k], true
}

func (l *ackLog) close() error { return l.f.Close() }

// loadAcks reads an ack log back; keys are unique per write.
func loadAcks(path string) (map[string]string, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	acks := map[string]string{}
	sc := bufio.NewScanner(f)
	for n := 1; sc.Scan(); n++ {
		fields := strings.Fields(sc.Text())
		if len(fields) != 3 || fields[0] != "ack" {
			return nil, fmt.Errorf("%s:%d: malformed ack line %q", path, n, sc.Text())
		}
		if old, ok := acks[fields[1]]; ok && old != fields[2] {
			return nil, fmt.Errorf("%s:%d: key %s acknowledged as %q and %q", path, n, fields[1], old, fields[2])
		}
		acks[fields[1]] = fields[2]
	}
	return acks, sc.Err()
}

// missingAcks lists, sorted, every acknowledged write state does not hold
// with the acknowledged value.
func missingAcks(acks, state map[string]string) []string {
	var out []string
	for k, v := range acks {
		got, ok := state[k]
		switch {
		case !ok:
			out = append(out, k+" (absent)")
		case got != v:
			out = append(out, fmt.Sprintf("%s (holds %q, acknowledged %q)", k, got, v))
		}
	}
	sort.Strings(out)
	return out
}

func logTail(path string, n int) string {
	b, err := os.ReadFile(path)
	if err != nil {
		return err.Error()
	}
	lines := strings.Split(strings.TrimRight(string(b), "\n"), "\n")
	if len(lines) > n {
		lines = lines[len(lines)-n:]
	}
	return strings.Join(lines, "\n")
}
