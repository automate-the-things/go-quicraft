//go:build integration

// Package clusterproof runs a three-replica quicraft cluster as three OS
// processes, SIGKILLs a random replica for a number of cycles under
// concurrent writes, and all three at once every fourth cycle, restarts
// them on the same directories, and checks after every cycle and at the end
// that every acknowledged write is on every replica, read back through
// linearizable reads. A one-replica cycle also proves that writes and reads
// were answered while the replica was down, and every replica's state
// machine fails on an entry applied twice or out of order.
//
// Run it with `make test-clusterproof`; CLUSTERPROOF_ARGS passes the flags
// below, e.g. CLUSTERPROOF_TIMEOUT=1500s
// CLUSTERPROOF_ARGS='-clusterproof.cycles=50 -clusterproof.seed=7'.
// A failure prints the seed that reproduces the kill schedule.
package clusterproof

import (
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"maps"
	"math/rand/v2"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	quicraft "github.com/jeremyhahn/go-quicraft/pkg"
	"github.com/jeremyhahn/go-quicraft/test/netport"
	"github.com/jeremyhahn/go-quicraft/test/testpki"
)

var (
	flagCycles  = flag.Int("clusterproof.cycles", 10, "SIGKILL-restart cycles to run")
	flagSeed    = flag.Uint64("clusterproof.seed", 0, "seed of the kill schedule and the clients; 0 picks one from the clock")
	flagWriters = flag.Int("clusterproof.writers", 4, "concurrent writers")
	flagReaders = flag.Int("clusterproof.readers", 2, "concurrent linearizable readers")
	flagRTT     = flag.Uint64("clusterproof.rtt-ms", 20, "Host RTTMillisecond; elections take electionRTT of these")
	// flagAckEarly is the harness's negative check: writers record a write
	// as acknowledged before the cluster has committed (and so fsynced) it.
	// Writes sent to a replica that is down are then recorded but never
	// stored, and the harness must fail.
	flagAckEarly = flag.Bool("clusterproof.ack-before-commit", false,
		"NEGATIVE CHECK: record each write as acknowledged before it is committed; the run must fail")
)

const (
	replicas = 3
	// serveWait bounds a replica's start (process, WAL replay, election),
	// the whole recovery after all replicas were killed (every replica
	// restored from a snapshot and a new write acknowledged), the wait for
	// answered operations while one replica is down, and a cycle's
	// convergence on the acknowledged writes.
	serveWait = 60 * time.Second
	// downMin and downJitter set the least time a killed replica stays down.
	downMin    = 300 * time.Millisecond
	downJitter = 1200 * time.Millisecond
	// allKillEvery: every allKillEvery-th cycle SIGKILLs all replicas at
	// once instead of one.
	allKillEvery = 4
	// warmupAcks is how many writes the cluster must acknowledge before the
	// first kill.
	warmupAcks = 50
	// snapWait bounds the wait, before a kill, for a replica to save a
	// snapshot and compact its log, and, after the restart of a single
	// killed replica, for it to report the snapshot it recovered from;
	// serveWait bounds that report when all replicas were killed.
	snapWait = 2 * time.Minute
)

// replica is one replica process; start runs it again after a kill, with
// the same spec.
type replica struct {
	id       int
	spec     nodeSpec
	specPath string
	logPath  string
	proc     *proc // the current process, nil before the first start
}

// proc is one replica process and how it ended.
type proc struct {
	cmd    *exec.Cmd
	exited chan struct{} // closed once cmd.Wait has returned
	// killed is set before the harness sends SIGKILL (sigkill, or the test
	// context's cancel at the end); only an exit by that signal is expected.
	killed atomic.Bool
	err    error // cmd.Wait's result, set before exited is closed
}

// startProc starts cmd, closes logFile (when not nil) once it has exited,
// and records its exit status.
func startProc(cmd *exec.Cmd, logFile *os.File) (*proc, error) {
	p := &proc{cmd: cmd, exited: make(chan struct{})}
	cmd.Cancel = func() error {
		p.killed.Store(true)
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

// kill SIGKILLs the process, waits for it to be gone and returns exitFault.
func (p *proc) kill() error {
	select {
	case <-p.exited:
		// Already gone on its own: the SIGKILL below would not be what
		// ended it.
		return p.exitFault()
	default:
	}
	if err := p.sigkill(); err != nil {
		return err
	}
	<-p.exited
	return p.exitFault()
}

// sigkill marks the process killed and sends it SIGKILL without waiting for
// it to be gone.
func (p *proc) sigkill() error {
	p.killed.Store(true)
	if err := p.cmd.Process.Signal(syscall.SIGKILL); err != nil && !errors.Is(err, os.ErrProcessDone) {
		return fmt.Errorf("SIGKILL: %w", err)
	}
	return nil
}

// exitFault is nil while the process runs and after an exit by the SIGKILL
// the harness sent; any other exit is a fault.
func (p *proc) exitFault() error {
	select {
	case <-p.exited:
	default:
		return nil
	}
	var ee *exec.ExitError
	if p.killed.Load() && errors.As(p.err, &ee) {
		if ws, ok := ee.Sys().(syscall.WaitStatus); ok && ws.Signaled() && ws.Signal() == syscall.SIGKILL {
			return nil
		}
	}
	if p.err == nil {
		return errors.New("exited unexpectedly: exit status 0")
	}
	return fmt.Errorf("exited unexpectedly: %w", p.err)
}

// replicaExits is the first replica process exit that is a fault.
func (h *harness) replicaExits() error {
	for _, r := range h.reps {
		if r == nil || r.proc == nil {
			continue
		}
		if err := r.proc.exitFault(); err != nil {
			return fmt.Errorf("replica %d %w", r.id+1, err)
		}
	}
	return nil
}

// harness owns the replica processes and the clients.
type harness struct {
	t     *testing.T
	seed  uint64
	reps  [replicas]*replica
	http  *http.Client
	acks  *ackLog
	stop  atomic.Bool
	wg    sync.WaitGroup
	puts  atomic.Int64 // acknowledged writes
	reads atomic.Int64 // answered linearizable reads of acknowledged writes
	// down is the open window that counts the clients' writes and reads
	// during an outage or a recovery, nil when none is open.
	down   atomic.Pointer[downWindow]
	failMu sync.Mutex
	// clientErr is the first violation or harness error a client goroutine
	// saw; the main goroutine fails the test with it.
	clientErr error
}

// fatalf fails the test with the seed in the message, after the tails of
// the replicas' logs.
func (h *harness) fatalf(format string, args ...any) {
	h.t.Helper()
	for _, r := range h.reps {
		if r != nil {
			h.t.Logf("replica %d log tail (%s):\n%s", r.id+1, r.logPath, logTail(r.logPath, 30))
		}
	}
	h.t.Fatalf("clusterproof seed=%d: %s\nreproduce: %s",
		h.seed, fmt.Sprintf(format, args...), reproduceCommand(h.seed, testTimeout()))
}

// reproduceCommand is the command that reruns this schedule with the run's
// time limit: without it the Makefile's default CLUSTERPROOF_TIMEOUT, made
// for the default cycles, can stop a longer run before the failure it
// repeats.
func reproduceCommand(seed uint64, timeout string) string {
	return fmt.Sprintf("make test-clusterproof CLUSTERPROOF_TIMEOUT=%s CLUSTERPROOF_ARGS='%s'", timeout, reproduceArgs(seed))
}

// testTimeout is the running test binary's -test.timeout, as go test's
// -timeout accepts it.
func testTimeout() string {
	if f := flag.Lookup("test.timeout"); f != nil {
		return f.Value.String()
	}
	return "0"
}

func TestClusterproof_ReproduceCommand(t *testing.T) {
	got := reproduceCommand(7, "25m0s")
	want := "make test-clusterproof CLUSTERPROOF_TIMEOUT=25m0s CLUSTERPROOF_ARGS='" + reproduceArgs(7) + "'"
	if got != want {
		t.Errorf("reproduceCommand(7, 25m0s) = %q, want %q", got, want)
	}
	if !strings.Contains(got, "-clusterproof.seed=7 ") {
		t.Errorf("%q does not rerun seed 7", got)
	}
	// The running binary's limit, as go test -timeout takes it.
	d, err := time.ParseDuration(testTimeout())
	if err != nil {
		t.Fatalf("testTimeout() = %q: %v", testTimeout(), err)
	}
	if want := flag.Lookup("test.timeout").Value.(flag.Getter).Get().(time.Duration); d != want {
		t.Errorf("testTimeout() = %s, want the running -test.timeout %s", d, want)
	}
}

// reproduceArgs is the CLUSTERPROOF_ARGS that rerun this schedule: the seed
// and every other harness flag at its value for this run. The schedule is
// the seed's; timing still varies between runs.
func reproduceArgs(seed uint64) string {
	return fmt.Sprintf("-clusterproof.seed=%d -clusterproof.cycles=%d -clusterproof.writers=%d -clusterproof.readers=%d -clusterproof.rtt-ms=%d -clusterproof.ack-before-commit=%v",
		seed, *flagCycles, *flagWriters, *flagReaders, *flagRTT, *flagAckEarly)
}

func (h *harness) clientFail(err error) {
	h.failMu.Lock()
	defer h.failMu.Unlock()
	if h.clientErr == nil {
		h.clientErr = err
	}
}

func (h *harness) checkClients() {
	h.t.Helper()
	h.failMu.Lock()
	err := h.clientErr
	h.failMu.Unlock()
	if err != nil {
		h.fatalf("%v", err)
	}
	if err := h.replicaExits(); err != nil {
		h.fatalf("%v", err)
	}
}

// start runs replica r's process and returns once it has been started; the
// caller waits for it to serve.
func (h *harness) start(r *replica) {
	h.t.Helper()
	logFile, err := os.OpenFile(r.logPath, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o600)
	if err != nil {
		h.t.Fatalf("open replica log: %v", err)
	}
	cmd := exec.CommandContext(h.t.Context(), os.Args[0], "-test.run=^TestClusterproof_Node$", "-test.count=1", "-test.timeout=2h")
	// A race report must stop the child at once: a SIGKILLed child never
	// reaches the exit that -race would otherwise fail.
	gorace := "halt_on_error=1"
	if g := os.Getenv("GORACE"); g != "" {
		gorace = g + " " + gorace
	}
	cmd.Env = append(os.Environ(), nodeChildEnv+"=1", nodeSpecEnv+"="+r.specPath, "GORACE="+gorace)
	cmd.Stdout, cmd.Stderr = logFile, logFile
	p, err := startProc(cmd, logFile)
	if err != nil {
		logFile.Close()
		h.t.Fatalf("start replica %d: %v", r.id+1, err)
	}
	r.proc = p
}

// kill SIGKILLs replica r and waits for the process to be gone; a process
// that had already exited some other way fails the test.
func (h *harness) kill(r *replica) {
	h.t.Helper()
	if err := r.proc.kill(); err != nil {
		h.fatalf("kill replica %d: %v", r.id+1, err)
	}
}

// killAll SIGKILLs every replica at once: each signal is sent before the
// harness waits for any process to be gone. A process that had already
// exited some other way fails the test.
func (h *harness) killAll() {
	h.t.Helper()
	h.checkClients()
	for _, r := range h.reps {
		if err := r.proc.sigkill(); err != nil {
			h.fatalf("kill replica %d: %v", r.id+1, err)
		}
	}
	for _, r := range h.reps {
		<-r.proc.exited
		if err := r.proc.exitFault(); err != nil {
			h.fatalf("kill replica %d: %v", r.id+1, err)
		}
	}
}

// downWindow is one outage's count of the client operations called and
// answered while it is open. Every window is its own object, and its counts
// are reachable only through it: an operation that ends after its window
// closed cannot add to a later one.
type downWindow struct {
	mu            sync.Mutex
	closed        bool
	writes, reads int64
	firstWrite    time.Time // when the first write was counted
}

// openDown makes a new window the current one and returns it; the previous
// one must be closed.
func (h *harness) openDown() *downWindow {
	d := &downWindow{}
	h.down.Store(d)
	return d
}

// closeDown closes the current window; none is open afterwards.
func (h *harness) closeDown() {
	if d := h.down.Swap(nil); d != nil {
		d.mu.Lock()
		d.closed = true
		d.mu.Unlock()
	}
}

// beginDown is called before an operation is sent and returns the window it
// belongs to, nil when none is open; done is called on that window once the
// operation was answered.
func (h *harness) beginDown() *downWindow { return h.down.Load() }

// done counts an answered operation, unless it was called with no window
// open (d is nil) or its window has closed since.
func (d *downWindow) done(write bool) {
	if d == nil {
		return
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	switch {
	case d.closed:
	case write:
		if d.writes == 0 {
			d.firstWrite = time.Now()
		}
		d.writes++
	default:
		d.reads++
	}
}

// counts returns the writes and reads counted so far and the time of the
// first write, zero when there is none.
func (d *downWindow) counts() (writes, reads int64, firstWrite time.Time) {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.writes, d.reads, d.firstWrite
}

// hold waits until at least minDown has passed since start and the window
// has counted a write and, with needReads, a read; it returns the
// counts. Past limit from start it returns them with an error. check runs
// on every poll.
func (d *downWindow) hold(start time.Time, minDown, limit time.Duration, needReads bool, check func()) (int64, int64, error) {
	for {
		check()
		w, r, _ := d.counts()
		if time.Since(start) >= minDown && w > 0 && (r > 0 || !needReads) {
			return w, r, nil
		}
		if time.Since(start) > limit {
			return w, r, fmt.Errorf("%d writes and %d reads called after the kill were answered before the restart within %v; want both above zero", w, r, limit)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

// TestClusterproof_CheckerDownLoad: a down window whose writes are blocked
// fails hold with its message, even with reads answered; an operation
// called before the window opened, or answered after it closed, does not
// count; a window with a write and a read answered passes.
func TestClusterproof_CheckerDownLoad(t *testing.T) {
	h := &harness{t: t}
	early := h.beginDown()
	d := h.openDown()
	blocked := h.beginDown() // a write that is never answered while down
	early.done(true)
	h.beginDown().done(false)
	w, r, err := d.hold(time.Now(), 0, 100*time.Millisecond, true, func() {})
	if err == nil || !strings.Contains(err.Error(), "called after the kill were answered before the restart") {
		t.Fatalf("hold with writes blocked = (%d, %d, %v), want the down-load failure", w, r, err)
	}
	if w != 0 || r != 1 {
		t.Fatalf("hold counted %d writes and %d reads, want 0 and 1", w, r)
	}
	h.closeDown()
	blocked.done(true)
	if n, _, _ := d.counts(); n != 0 {
		t.Fatalf("a write answered after the restart counted: %d", n)
	}

	d = h.openDown()
	h.beginDown().done(true)
	h.beginDown().done(false)
	if w, r, err := d.hold(time.Now(), 0, time.Second, true, func() {}); err != nil || w != 1 || r != 1 {
		t.Fatalf("hold with a write and a read answered = (%d, %d, %v), want (1, 1, nil)", w, r, err)
	}
	h.closeDown()
}

func (h *harness) url(r *replica, path string, q url.Values) string {
	u := "http://" + r.spec.HTTPAddr + path
	if q != nil {
		u += "?" + q.Encode()
	}
	return u
}

// do sends one request to a replica, bound to the test's context.
func (h *harness) do(method, u string) (*http.Response, error) {
	req, err := http.NewRequestWithContext(h.t.Context(), method, u, nil)
	if err != nil {
		return nil, err
	}
	return h.http.Do(req)
}

// put asks replica r to commit put(k, v); nil means acknowledged.
func (h *harness) put(r *replica, k, v string) error {
	resp, err := h.do(http.MethodPost, h.url(r, "/put", url.Values{"k": {k}, "v": {v}}))
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	b, _ := io.ReadAll(resp.Body)
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("put %s on replica %d: %s: %s", k, r.id+1, resp.Status, strings.TrimSpace(string(b)))
	}
	return nil
}

// get is a linearizable read of k on replica r. A non-nil error means the
// read was not answered.
func (h *harness) get(r *replica, k string) (string, bool, error) {
	resp, err := h.do(http.MethodGet, h.url(r, "/get", url.Values{"k": {k}}))
	if err != nil {
		return "", false, err
	}
	defer resp.Body.Close()
	b, err := io.ReadAll(resp.Body)
	if err != nil {
		return "", false, err
	}
	switch resp.StatusCode {
	case http.StatusOK:
		return string(b), true, nil
	case http.StatusNotFound:
		return "", false, nil
	default:
		return "", false, fmt.Errorf("get %s on replica %d: %s: %s", k, r.id+1, resp.Status, strings.TrimSpace(string(b)))
	}
}

// all is a linearizable read of replica r's whole state.
func (h *harness) all(r *replica) (map[string]string, error) {
	resp, err := h.do(http.MethodGet, h.url(r, "/all", nil))
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	b, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, err
	}
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("all on replica %d: %s: %s", r.id+1, resp.Status, strings.TrimSpace(string(b)))
	}
	state := map[string]string{}
	if err := json.Unmarshal(b, &state); err != nil {
		// A 200 answer is a completed read: an undecodable one is a
		// fault of the replica, not unavailability, so it is not retried.
		h.fatalf("all on replica %d: decode a 200 answer: %v", r.id+1, err)
	}
	return state, nil
}

// snap reads replica r's snapshot record (GET /snap).
func (h *harness) snap(r *replica) (snapStatus, error) {
	var s snapStatus
	resp, err := h.do(http.MethodGet, h.url(r, "/snap", nil))
	if err != nil {
		return s, err
	}
	defer resp.Body.Close()
	b, err := io.ReadAll(resp.Body)
	if err != nil {
		return s, err
	}
	if resp.StatusCode != http.StatusOK {
		return s, fmt.Errorf("snap on replica %d: %s: %s", r.id+1, resp.Status, strings.TrimSpace(string(b)))
	}
	return s, json.Unmarshal(b, &s)
}

// waitSnap waits, within snapWait, until replica r's snapshot record
// satisfies ok, and fails naming want if it does not.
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
			h.fatalf("replica %d: no %s within %v: record %+v, err %v", r.id+1, want, snapWait, s, err)
		}
		time.Sleep(50 * time.Millisecond)
	}
}

// waitServing waits until replica r answers a linearizable read, which needs
// its process up and a leader it can reach.
func (h *harness) waitServing(r *replica) {
	h.t.Helper()
	deadline := time.Now().Add(serveWait)
	var err error
	for time.Now().Before(deadline) {
		select {
		case <-r.proc.exited:
			h.fatalf("replica %d exited before it served: %v", r.id+1, r.proc.err)
		default:
		}
		if _, _, err = h.get(r, "probe"); err == nil {
			return
		}
		time.Sleep(50 * time.Millisecond)
	}
	h.fatalf("replica %d did not serve a linearizable read within %v: %v", r.id+1, serveWait, err)
}

// recoverAll restarts every replica and waits until each one has recovered
// from a snapshot and a write called after the first restart call was
// acknowledged, both no later than limit after that call. It decides on the
// times of the probe answers and of the acknowledgement, not on when it
// polls. It returns the replicas' snapshot records and the time the recovery
// took (on an error, the time spent), and on an error what was missing. The
// writers must be running; check runs on every poll.
//
// Each replica is probed in a goroutine of its own, at most one probe at a
// time, so a slow probe delays no other replica's. probe must therefore not
// end the test; restart and check run on the calling goroutine and may. No
// probe outlives the call: when the limit has passed, it waits for the
// outstanding ones, which adds at most one probe's own bound to a failing
// call (allKillCycle's probe: two requests of at most 10s each).
func (h *harness) recoverAll(limit time.Duration, restart func(i int), probe func(i int) (snapStatus, error), check func()) ([replicas]snapStatus, time.Duration, error) {
	var (
		recs      [replicas]snapStatus
		errs      [replicas]error // of the last probe
		recovered [replicas]bool
		last      time.Time // when the last replica's recovery was reported

		wg      sync.WaitGroup
		probing [replicas]bool // a probe is outstanding
	)
	start := time.Now()
	deadline := start.Add(limit)
	type answer struct {
		i   int
		rec snapStatus
		err error
		at  time.Time // when the probe returned
	}
	// One slot for each replica's only outstanding probe: no send blocks.
	answers := make(chan answer, replicas)
	record := func(a answer) {
		probing[a.i] = false
		recs[a.i], errs[a.i] = a.rec, a.err
		switch {
		case a.err != nil || a.rec.Recovered == 0 || a.rec.SMRecoveries == 0:
		case a.at.After(deadline):
			errs[a.i] = fmt.Errorf("answered only after %v", a.at.Sub(start))
		default:
			recovered[a.i] = true
			if a.at.After(last) {
				last = a.at
			}
		}
	}
	win := h.openDown()
	defer h.closeDown()
	defer wg.Wait() // for a check that ends the test
	for i := range recs {
		errs[i] = errors.New("no probe before the limit")
		restart(i)
	}
	for {
		check()
		// The clock is read before the window: a write acknowledged in time
		// is then in the counts of the poll that gives up.
		now := time.Now()
		if now.After(deadline) {
			// A new probe would be late. An outstanding one may have
			// answered in time without its answer being read yet.
			wg.Wait()
		}
		// The finished answers are recorded before the replicas to probe are
		// chosen: a replica whose probe failed since the last poll is then
		// probed again in this poll, not one poll later.
		for n := len(answers); n > 0; n-- {
			record(<-answers)
		}
		if !now.After(deadline) {
			for i := range recs {
				if recovered[i] || probing[i] {
					continue
				}
				probing[i] = true
				wg.Go(func() {
					rec, err := probe(i)
					answers <- answer{i: i, rec: rec, err: err, at: time.Now()}
				})
			}
		}
		_, _, wrote := win.counts()
		acked := !wrote.IsZero() && !wrote.After(deadline)
		if acked && recovered == [replicas]bool{true, true, true} {
			if wrote.After(last) {
				last = wrote
			}
			return recs, last.Sub(start), nil
		}
		if now.After(deadline) {
			var missing []string
			for i, ok := range recovered {
				if !ok {
					missing = append(missing, fmt.Sprintf("replica %d did not report a recovery from a snapshot within %v (last record %+v, last probe error: %v)",
						i+1, limit, recs[i], errs[i]))
				}
			}
			if !acked {
				missing = append(missing, fmt.Sprintf("no write called after the restart was acknowledged within %v", limit))
			}
			return recs, time.Since(start), errors.New(strings.Join(missing, "; "))
		}
		time.Sleep(20 * time.Millisecond)
	}
}

// allKillCycle is cycle c with every replica SIGKILLed at once: no quorum
// survives, so every acknowledged write must come back from the replicas'
// own disks. Each replica must have saved a snapshot and compacted its log
// before the kill and recover from a snapshot after the restart; the cluster
// stays down for down; then, within serveWait of the restart, every replica
// must serve and report its recovery and the cluster must acknowledge a new
// write. After that every acknowledged write, the new one included, must be
// on every replica.
func (h *harness) allKillCycle(c int, down time.Duration) {
	h.t.Helper()
	var pre [replicas]snapStatus
	for i, r := range h.reps {
		pre[i] = h.waitSnap(r, "a snapshot save and a log compaction before the kill", preKillReady)
	}
	h.killAll()
	// Every replica is down: the time it stays so is the seed's schedule,
	// not a wait for a condition.
	time.Sleep(down)
	// probe runs outside the test's goroutine: get and snap only return
	// errors, they never end the test.
	probe := func(i int) (snapStatus, error) {
		if _, _, err := h.get(h.reps[i], "probe"); err != nil {
			return snapStatus{}, err
		}
		return h.snap(h.reps[i])
	}
	post, took, err := h.recoverAll(serveWait, func(i int) { h.start(h.reps[i]) }, probe, h.checkClients)
	if err != nil {
		h.fatalf("cycle %d: all replicas restarted: %v", c, err)
	}
	n := h.converge(fmt.Sprintf("cycle %d", c), false)
	h.checkClients()
	h.t.Logf("cycle %d: SIGKILLed all %d replicas at once for %v (snapshots at %v); recovered from snapshots %v and acknowledged a new write %v after the restart; all %d acknowledged writes on every replica",
		c, replicas, down.Round(time.Millisecond), pre, post, took.Round(time.Millisecond), n)
}

// writer proposes unique keys to random replicas, a dead one included, and
// records each write durably before counting it as acknowledged.
func (h *harness) writer(w int) {
	defer h.wg.Done()
	rng := rand.New(rand.NewPCG(h.seed, uint64(1000+w)))
	for seq := 0; !h.stop.Load(); seq++ {
		k, v := fmt.Sprintf("w%d-%d", w, seq), fmt.Sprintf("%016x", rng.Uint64())
		r := h.reps[rng.IntN(replicas)]
		if *flagAckEarly {
			if err := h.acks.record(k, v); err != nil {
				h.clientFail(fmt.Errorf("ack log: %w", err))
				return
			}
			h.puts.Add(1)
			win := h.beginDown()
			if h.put(r, k, v) != nil {
				time.Sleep(20 * time.Millisecond)
			} else {
				win.done(true)
			}
			continue
		}
		win := h.beginDown()
		if err := h.put(r, k, v); err != nil {
			time.Sleep(20 * time.Millisecond)
			continue
		}
		if err := h.acks.record(k, v); err != nil {
			h.clientFail(fmt.Errorf("ack log: %w", err))
			return
		}
		win.done(true)
		h.puts.Add(1)
	}
}

// reader reads acknowledged writes back through random replicas. Every key
// it picks was acknowledged (and its ack fsynced) before the read started,
// so a linearizable read that answers must return the acknowledged value.
func (h *harness) reader(n int) {
	defer h.wg.Done()
	rng := rand.New(rand.NewPCG(h.seed, uint64(2000+n)))
	for !h.stop.Load() {
		k, want, ok := h.acks.pick(rng.IntN(1 << 30))
		if !ok {
			time.Sleep(10 * time.Millisecond)
			continue
		}
		r := h.reps[rng.IntN(replicas)]
		win := h.beginDown()
		got, found, err := h.get(r, k)
		if err != nil {
			time.Sleep(20 * time.Millisecond)
			continue
		}
		if !found || got != want {
			h.clientFail(fmt.Errorf("linearizable read of %s on replica %d returned (%q, found=%v) after the write of %q was acknowledged",
				k, r.id+1, got, found, want))
			return
		}
		win.done(false)
		h.reads.Add(1)
	}
}

// converge checks that every replica's linearizable state holds every write
// in the durable ack log. It fails at once, naming the lost writes, on an
// answered read that lacks one, and after serveWait when a replica answered no
// read. With equal set, it also waits until the replicas'
// states are identical (the clients must be stopped for that).
func (h *harness) converge(what string, equal bool) int {
	h.t.Helper()
	acks, err := loadAcks(h.acks.path)
	if err != nil {
		h.fatalf("%s: read ack log: %v", what, err)
	}
	deadline := time.Now().Add(serveWait)
	states := make([]map[string]string, replicas)
	// The ack set was read before any GET /all below started, and GET /all
	// is a linearizable read: a read that answers and lacks an
	// acknowledged write, or holds another value for it, is a stale read
	// and fails at once. Only an unavailable read (transport error, no
	// leader, any non-200 answer) is retried until the deadline.
	for i, r := range h.reps {
		for {
			state, err := h.all(r)
			if err == nil {
				if err := ackedState(acks, state); err != nil {
					h.fatalf("%s: replica %d %v", what, r.id+1, err)
				}
				states[i] = state
				break
			}
			if time.Now().After(deadline) {
				h.fatalf("%s: replica %d answered no linearizable read within %v: %v", what, r.id+1, serveWait, err)
			}
			time.Sleep(100 * time.Millisecond)
		}
	}
	for equal {
		if maps.Equal(states[0], states[1]) && maps.Equal(states[1], states[2]) {
			break
		}
		if time.Now().After(deadline) {
			h.fatalf("%s: replica states differ after the clients stopped (%d, %d, %d keys)",
				what, len(states[0]), len(states[1]), len(states[2]))
		}
		time.Sleep(100 * time.Millisecond)
		if err := refreshStates(states, acks, func(i int) (map[string]string, error) { return h.all(h.reps[i]) }); err != nil {
			h.fatalf("%s: %v", what, err)
		}
	}
	return len(acks)
}

// refreshStates reads every replica's state again with fetch and stores each
// answered read in states, but only once it holds every acknowledged write:
// a read that answers without one, or with another value for one, is a stale
// linearizable read and is returned as an error at once, not stored. An
// unavailable read (fetch returns an error) leaves states[i] as it was.
func refreshStates(states []map[string]string, acks map[string]string, fetch func(i int) (map[string]string, error)) error {
	for i := range states {
		s, err := fetch(i)
		if err != nil {
			continue
		}
		if err := ackedState(acks, s); err != nil {
			return fmt.Errorf("replica %d %w", i+1, err)
		}
		states[i] = s
	}
	return nil
}

// ackedState reports, naming at most ten, the acknowledged writes state does
// not hold with the acknowledged value.
func ackedState(acks, state map[string]string) error {
	missing := missingAcks(acks, state)
	if len(missing) == 0 {
		return nil
	}
	n := len(missing)
	if n > 10 {
		missing = append(missing[:10], fmt.Sprintf("... %d more", n-10))
	}
	return fmt.Errorf("lost %d of %d acknowledged writes (linearizable GET /all): %s", n, len(acks), strings.Join(missing, ", "))
}

// TestClusterproof_CheckerRefresh: the final convergence retry must check
// every answered replacement state against the acknowledgement set. A read
// that lacks an acknowledged write, or holds another value for it, fails at
// once and is not stored; an unavailable read keeps the previous state.
func TestClusterproof_CheckerRefresh(t *testing.T) {
	acks := map[string]string{"a": "1", "b": "2"}
	good := map[string]string{"a": "1", "b": "2"}
	states := []map[string]string{good, good, good}
	fetch := func(i int) (map[string]string, error) {
		switch i {
		case 0:
			return map[string]string{"a": "1", "b": "2", "c": "3"}, nil
		case 1:
			return nil, fmt.Errorf("unavailable")
		default:
			return map[string]string{"a": "1"}, nil
		}
	}
	err := refreshStates(states, acks, fetch)
	if err == nil || !lostAcksRE.MatchString(err.Error()) || !strings.Contains(err.Error(), "replica 3") {
		t.Fatalf("refreshStates with a stale replica 3 = %v, want replica 3 lost acknowledged writes", err)
	}
	if !maps.Equal(states[2], good) {
		t.Fatalf("refreshStates stored the stale state %v", states[2])
	}
	if !maps.Equal(states[1], good) {
		t.Fatalf("refreshStates replaced an unavailable replica's state with %v", states[1])
	}

	wrong := func(int) (map[string]string, error) { return map[string]string{"a": "1", "b": "9"}, nil }
	if err := refreshStates([]map[string]string{good}, acks, wrong); err == nil || !strings.Contains(err.Error(), `holds "9"`) {
		t.Fatalf("refreshStates with a wrong acknowledged value = %v, want a failure naming it", err)
	}
	if err := refreshStates(states, acks, func(int) (map[string]string, error) { return good, nil }); err != nil {
		t.Fatalf("refreshStates with complete states = %v", err)
	}
}

// TestClusterproof_CheckerExit: a replica process that exits other than by
// the SIGKILL the harness sent (a clean exit, an exit code, a signal the
// harness did not send) fails the harness; a running replica and one the
// harness SIGKILLed do not.
func TestClusterproof_CheckerExit(t *testing.T) {
	sh := func(script string) *proc {
		t.Helper()
		p, err := startProc(exec.CommandContext(t.Context(), "/bin/sh", "-c", script), nil)
		if err != nil {
			t.Fatalf("start %q: %v", script, err)
		}
		t.Cleanup(func() { _ = p.kill() })
		return p
	}
	h := &harness{t: t}
	for i := range replicas {
		h.reps[i] = &replica{id: i, proc: sh("exec sleep 60")}
	}
	if err := h.reps[0].proc.kill(); err != nil {
		t.Fatalf("a harness SIGKILL is a fault: %v", err)
	}
	if err := h.replicaExits(); err != nil {
		t.Fatalf("running and harness-killed replicas = %v, want nil", err)
	}
	for _, script := range []string{"exit 0", "exit 3", "kill -9 $$"} {
		p := sh(script)
		<-p.exited
		h.reps[2].proc = p
		err := h.replicaExits()
		if err == nil || !strings.Contains(err.Error(), "replica 3") {
			t.Fatalf("replica exit by %q = %v, want a fault naming replica 3", script, err)
		}
		if err := p.kill(); err == nil {
			t.Fatalf("SIGKILL after the exit by %q hid it", script)
		}
	}
}

// logTail returns the last n lines of a file, for a failure report.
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

// probeIdentity is the node identity a Host with mtls has, which the
// replicas need in their shard config before any of them starts.
func probeIdentity(t *testing.T, files testpki.Files) string {
	t.Helper()
	mtls, err := loadMTLS(files.CAFile, files.CertFile, files.KeyFile)
	if err != nil {
		t.Fatalf("load mTLS: %v", err)
	}
	cfg := hostConfig("127.0.0.1:0", t.TempDir(), t.TempDir(), *flagRTT, mtls)
	cfg.NoSyncWAL = true
	h, err := quicraft.NewHost(cfg, quicraft.WithoutEncryption())
	if err != nil {
		t.Fatalf("identity probe host: %v", err)
	}
	defer h.Close()
	return h.NodeIdentity()
}

// TestClusterproof_SIGKILL is the harness: three replica processes with WAL
// fsync on, a random replica SIGKILLed and restarted each cycle (all three
// every allKillEvery-th cycle) under concurrent writes and linearizable
// reads, and every acknowledged write checked on every replica after each
// cycle and at the end.
func TestClusterproof_SIGKILL(t *testing.T) {
	if os.Getenv(nodeChildEnv) == "1" {
		t.Skip("replica process")
	}
	seed := *flagSeed
	if seed == 0 {
		seed = uint64(time.Now().UnixNano())
	}
	h := &harness{t: t, seed: seed, http: &http.Client{Timeout: 10 * time.Second}}
	t.Cleanup(func() {
		if t.Failed() {
			t.Logf("clusterproof FAILED with seed=%d", seed)
		}
	})
	t.Logf("clusterproof: seed=%d cycles=%d writers=%d readers=%d ack-before-commit=%v",
		seed, *flagCycles, *flagWriters, *flagReaders, *flagAckEarly)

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
				ReplicaID:      uint64(i + 1),
				RaftAddr:       members[uint64(i+1)],
				HTTPAddr:       netport.MustReserveTCP(t.Fatalf),
				WALDir:         filepath.Join(rdir, "wal"),
				NodeHostDir:    filepath.Join(rdir, "nodehost"),
				CAFile:         files[i].CAFile,
				CertFile:       files[i].CertFile,
				KeyFile:        files[i].KeyFile,
				RTTMillisecond: *flagRTT,
				Members:        members,
				Identities:     idents,
			},
			specPath: filepath.Join(dir, fmt.Sprintf("replica-%d.json", i+1)),
			logPath:  filepath.Join(dir, fmt.Sprintf("replica-%d.log", i+1)),
		}
		b, err := json.Marshal(r.spec)
		if err != nil {
			t.Fatalf("encode spec: %v", err)
		}
		if err := os.WriteFile(r.specPath, b, 0o600); err != nil {
			t.Fatalf("write spec: %v", err)
		}
		h.reps[i] = r
	}
	acks, err := openAckLog(filepath.Join(dir, "acks"))
	if err != nil {
		t.Fatalf("open ack log: %v", err)
	}
	h.acks = acks
	t.Cleanup(func() { _ = acks.close() })

	for _, r := range h.reps {
		h.start(r)
	}
	t.Cleanup(func() {
		h.stop.Store(true)
		h.wg.Wait()
		// The test context is cancelled before cleanup runs and its
		// cancel SIGKILLs every replica still up (and marks it killed),
		// so any fault left here is an exit the harness did not cause,
		// one after the final GET /all included.
		for _, r := range h.reps {
			if err := r.proc.kill(); err != nil {
				t.Errorf("clusterproof seed=%d: replica %d %v\nreplica log tail (%s):\n%s",
					seed, r.id+1, err, r.logPath, logTail(r.logPath, 30))
			}
		}
	})
	for _, r := range h.reps {
		h.waitServing(r)
	}

	for w := range *flagWriters {
		h.wg.Add(1)
		go h.writer(w)
	}
	for n := range *flagReaders {
		h.wg.Add(1)
		go h.reader(n)
	}
	deadline := time.Now().Add(serveWait)
	for h.puts.Load() < warmupAcks {
		if time.Now().After(deadline) {
			h.fatalf("the cluster acknowledged %d writes within %v, want %d before the first kill", h.puts.Load(), serveWait, warmupAcks)
		}
		h.checkClients()
		time.Sleep(20 * time.Millisecond)
	}

	rng := rand.New(rand.NewPCG(seed, 0))
	for c := 1; c <= *flagCycles; c++ {
		victim := h.reps[rng.IntN(replicas)]
		down := downMin + time.Duration(rng.Int64N(int64(downJitter)))
		if c%allKillEvery == 0 {
			h.allKillCycle(c, down)
			continue
		}
		// The kill must land on a replica that has saved a snapshot and
		// compacted its log in this process, so the restart has to recover
		// from a snapshot, not replay the whole log.
		pre := h.waitSnap(victim, "a snapshot save and a log compaction before the kill",
			preKillReady)
		h.kill(victim)
		// The replica stays down for down and, within serveWait, until a
		// write and (with readers on) a read called after the kill were
		// answered by the other two: proof the cluster served while it
		// was down.
		win := h.openDown()
		writes, reads, err := win.hold(time.Now(), down, serveWait, *flagReaders > 0, h.checkClients)
		h.closeDown()
		if err != nil {
			h.fatalf("cycle %d: replica %d down: %v", c, victim.id+1, err)
		}
		h.start(victim)
		h.waitServing(victim)
		post := h.waitSnap(victim, "a recovery from a snapshot after the restart",
			func(s snapStatus) bool { return s.Recovered > 0 && s.SMRecoveries > 0 })
		n := h.converge(fmt.Sprintf("cycle %d", c), false)
		h.checkClients()
		t.Logf("cycle %d: SIGKILLed replica %d (snapshot at index %d, log compacted through %d); %d writes and %d reads called after the kill answered before the restart; recovered from snapshot index %d; all %d acknowledged writes on every replica",
			c, victim.id+1, pre.Created, pre.Compacted, writes, reads, post.Recovered, n)
	}

	h.stop.Store(true)
	h.wg.Wait()
	h.checkClients()
	n := h.converge("final", true)
	h.checkClients()
	// With -clusterproof.readers=0 no reader runs, so there is no read to
	// count; the acknowledged writes are still checked through GET /all.
	if *flagReaders > 0 && h.reads.Load() == 0 {
		h.fatalf("no linearizable read of an acknowledged write was answered")
	}
	t.Logf("final: %d acknowledged writes on all %d replicas, replica states identical; %d linearizable reads matched",
		n, replicas, h.reads.Load())
}
