//go:build integration

package clusterproof

import (
	"errors"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"
)

// TestClusterproof_CheckerDownWindowCarryover: a write and a read begun in
// one outage and answered in the next count in neither, and the next outage
// still needs operations of its own.
func TestClusterproof_CheckerDownWindowCarryover(t *testing.T) {
	h := &harness{t: t}
	h.openDown()
	write, read := h.beginDown(), h.beginDown()
	h.closeDown()
	second := h.openDown()
	defer h.closeDown()
	write.done(true)
	read.done(false)
	if w, r, first := second.counts(); w != 0 || r != 0 || !first.IsZero() {
		t.Fatalf("the second window counts %d writes and %d reads of the first (first write %v), want none", w, r, first)
	}
	if w, r, err := second.hold(time.Now(), 0, 50*time.Millisecond, true, func() {}); err == nil ||
		!strings.Contains(err.Error(), "called after the kill were answered before the restart") {
		t.Fatalf("hold on a window without operations of its own = (%d, %d, %v), want the down-load failure", w, r, err)
	}

	h.beginDown().done(true)
	h.beginDown().done(false)
	if w, r, err := second.hold(time.Now(), 0, time.Second, true, func() {}); err != nil || w != 1 || r != 1 {
		t.Fatalf("hold with a write and a read of the second window = (%d, %d, %v), want (1, 1, nil)", w, r, err)
	}
}

// TestClusterproof_CheckerRecoveryDeadline: recoverAll accepts a full-cluster
// restart only when, within the limit counted from the first restart call,
// every replica reported a recovery from a snapshot and a write called after
// that restart was acknowledged. It runs on the fake clock, without replica
// processes.
func TestClusterproof_CheckerRecoveryDeadline(t *testing.T) {
	const (
		limit   = 60 * time.Second
		noWrite = "no write called after the restart was acknowledged within 1m0s"
	)
	recovered := snapStatus{Created: 500, Compacted: 400, Recovered: 500, SMRecoveries: 1}
	noRestart := func(int) {}
	noCheck := func() {}
	allRecovered := func(int) (snapStatus, error) { return recovered, nil }

	// finishWrite reports the write begun in win as acknowledged after d,
	// and writeDuring does so for a write it begins half way through d.
	finishWrite := func(win *downWindow, d time.Duration) {
		go func() {
			time.Sleep(d)
			win.done(true)
		}()
	}
	writeDuring := func(h *harness, d time.Duration) {
		go func() {
			time.Sleep(d / 2)
			win := h.beginDown()
			time.Sleep(d - d/2)
			win.done(true)
		}()
	}
	// wantMissing requires an error that names exactly the given replicas
	// and, with write set, the missing write.
	wantMissing := func(t *testing.T, err error, write bool, reps ...string) {
		t.Helper()
		if err == nil {
			t.Fatal("recoverAll accepted the recovery, want an error")
		}
		want := map[string]bool{noWrite: write, "replica 1": false, "replica 2": false, "replica 3": false}
		for _, r := range reps {
			want[r] = true
		}
		for s, named := range want {
			if strings.Contains(err.Error(), s) != named {
				t.Errorf("recoverAll error %q: names %q = %v, want %v", err, s, !named, named)
			}
		}
	}
	run := func(name string, f func(t *testing.T, h *harness)) {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				h := &harness{t: t}
				f(t, h)
				if h.beginDown() != nil {
					t.Error("recoverAll left its window open")
				}
			})
		})
	}

	run("in_time", func(t *testing.T, h *harness) {
		start := time.Now()
		up := [replicas]time.Duration{5 * time.Second, 20 * time.Second, 58 * time.Second}
		probe := func(i int) (snapStatus, error) {
			if time.Since(start) < up[i] {
				return snapStatus{}, errors.New("not serving")
			}
			return recovered, nil
		}
		writeDuring(h, 59*time.Second)
		recs, took, err := h.recoverAll(limit, noRestart, probe, noCheck)
		if err != nil {
			t.Fatalf("recoverAll = %v, want nil", err)
		}
		if want := [replicas]snapStatus{recovered, recovered, recovered}; recs != want {
			t.Errorf("recoverAll records = %+v, want %+v", recs, want)
		}
		if took != 59*time.Second {
			t.Errorf("recoverAll took %v, want 59s, the time of the write", took)
		}
	})

	run("slow_restart", func(t *testing.T, h *harness) {
		restart := func(i int) {
			time.Sleep(25 * time.Second)
			if i == replicas-1 {
				h.beginDown().done(true)
			}
		}
		_, _, err := h.recoverAll(limit, restart, allRecovered, noCheck)
		wantMissing(t, err, true, "replica 1", "replica 2", "replica 3")
	})

	run("old_acknowledgement", func(t *testing.T, h *harness) {
		finishWrite(h.beginDown(), time.Second)
		_, _, err := h.recoverAll(limit, noRestart, allRecovered, noCheck)
		wantMissing(t, err, true)
	})

	run("late_write", func(t *testing.T, h *harness) {
		start := time.Now()
		blocked := false
		check := func() {
			if !blocked && time.Since(start) >= 59*time.Second {
				blocked = true
				time.Sleep(63*time.Second - time.Since(start))
			}
		}
		writeDuring(h, 61*time.Second)
		_, _, err := h.recoverAll(limit, noRestart, allRecovered, check)
		wantMissing(t, err, true)
	})

	run("late_snapshot", func(t *testing.T, h *harness) {
		start := time.Now()
		probe := func(i int) (snapStatus, error) {
			if i == 2 {
				time.Sleep(61*time.Second - time.Since(start))
			}
			return recovered, nil
		}
		writeDuring(h, time.Second)
		_, _, err := h.recoverAll(limit, noRestart, probe, noCheck)
		wantMissing(t, err, false, "replica 3")
	})

	// One replica's probe takes 40s; the others need two of 15s each. One
	// after another they would take 70s.
	run("slow_probe_in_time", func(t *testing.T, h *harness) {
		var probes [replicas]atomic.Int32
		probe := func(i int) (snapStatus, error) {
			n := probes[i].Add(1)
			if i == 0 {
				time.Sleep(40 * time.Second)
				return recovered, nil
			}
			time.Sleep(15 * time.Second)
			if n < 2 {
				return snapStatus{}, errors.New("not serving")
			}
			return recovered, nil
		}
		writeDuring(h, time.Second)
		recs, took, err := h.recoverAll(limit, noRestart, probe, noCheck)
		if err != nil {
			t.Fatalf("recoverAll = %v, want nil", err)
		}
		if want := [replicas]snapStatus{recovered, recovered, recovered}; recs != want {
			t.Errorf("recoverAll records = %+v, want %+v", recs, want)
		}
		if took != 40*time.Second {
			t.Errorf("recoverAll took %v, want 40s, the time of the slow probe", took)
		}
		for i, want := range [replicas]int32{1, 2, 2} {
			if n := probes[i].Load(); n != want {
				t.Errorf("replica %d was probed %d times, want %d", i+1, n, want)
			}
		}
	})

	run("slow_probe_late", func(t *testing.T, h *harness) {
		var answered atomic.Bool
		probe := func(i int) (snapStatus, error) {
			if i == 0 {
				time.Sleep(65 * time.Second)
				answered.Store(true)
				return recovered, nil
			}
			time.Sleep(5 * time.Second)
			return recovered, nil
		}
		writeDuring(h, time.Second)
		_, took, err := h.recoverAll(limit, noRestart, probe, noCheck)
		wantMissing(t, err, false, "replica 1")
		if !answered.Load() {
			t.Error("recoverAll returned with a probe outstanding")
		}
		if took != 65*time.Second {
			t.Errorf("recoverAll gave up after %v, want 65s, the end of the slow probe", took)
		}
	})

	// Polls fall on multiples of 20ms. The first probe of replica 3 fails at
	// 59.965s, so only a retry in the poll at 59.980s, the next one, answers
	// within the limit.
	run("retry_in_last_poll", func(t *testing.T, h *harness) {
		var probes atomic.Int32
		probe := func(i int) (snapStatus, error) {
			if i != 2 {
				return recovered, nil
			}
			if probes.Add(1) == 1 {
				time.Sleep(59965 * time.Millisecond)
				return snapStatus{}, errors.New("not serving")
			}
			time.Sleep(10 * time.Millisecond)
			return recovered, nil
		}
		writeDuring(h, time.Second)
		recs, took, err := h.recoverAll(limit, noRestart, probe, noCheck)
		if err != nil {
			t.Fatalf("recoverAll = %v, want nil", err)
		}
		if want := [replicas]snapStatus{recovered, recovered, recovered}; recs != want {
			t.Errorf("recoverAll records = %+v, want %+v", recs, want)
		}
		if took != 59990*time.Millisecond {
			t.Errorf("recoverAll took %v, want 59.99s, the time of the retry's answer", took)
		}
		if n := probes.Load(); n != 2 {
			t.Errorf("replica 3 was probed %d times, want 2", n)
		}
	})

	run("no_snapshot_recovery", func(t *testing.T, h *harness) {
		probe := func(i int) (snapStatus, error) {
			if i == 2 {
				return snapStatus{Created: 500}, nil
			}
			return recovered, nil
		}
		writeDuring(h, time.Second)
		_, took, err := h.recoverAll(limit, noRestart, probe, noCheck)
		wantMissing(t, err, false, "replica 3")
		if took > 61*time.Second {
			t.Errorf("recoverAll gave up after %v, want at most 61s", took)
		}
	})
}
