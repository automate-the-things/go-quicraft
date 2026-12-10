package buildgates

import (
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"testing"

	"gopkg.in/yaml.v3"
)

// integrationLegsJob is the part of a ci.yml job the integration legs pin
// reads: its needs, its matrix and its steps.
type integrationLegsJob struct {
	Needs    []string `yaml:"needs"`
	Strategy struct {
		Matrix struct {
			Shard   []string            `yaml:"shard"`
			Include []map[string]string `yaml:"include"`
		} `yaml:"matrix"`
	} `yaml:"strategy"`
	Steps []struct {
		Name string            `yaml:"name"`
		Env  map[string]string `yaml:"env"`
		Run  string            `yaml:"run"`
	} `yaml:"steps"`
}

// TestIntegrationRunsInParallelLegs pins the integration job's layout: it
// waits only on preflight, the full-tier jobs that used to queue behind it
// (netfault, fips, contrib-dragonboat) no longer do, soak still does, and the
// WAL-sync pass (#1164) runs as its own matrix legs while the package shards
// leave it out with IT_WALSYNC=0. The Makefile side: IT_WALSYNC defaults to 1
// and integration-test runs IT_WALSYNC_RUN only when it is 1, so a local
// `make integration-test` still runs every WAL-sync case.
func TestIntegrationRunsInParallelLegs(t *testing.T) {
	var wf struct {
		Jobs map[string]integrationLegsJob `yaml:"jobs"`
	}
	if err := yaml.Unmarshal([]byte(readRepoFile(t, ciWorkflowPath)), &wf); err != nil {
		t.Fatalf("%s does not parse: %v", ciWorkflowPath, err)
	}
	job := func(name string) integrationLegsJob {
		t.Helper()
		j, ok := wf.Jobs[name]
		if !ok {
			t.Fatalf("%s has no %s job", ciWorkflowPath, name)
		}
		return j
	}

	it := job("integration")
	// ci-template v1.85.0: the legs take the run's one integration image,
	// which the integration-image job builds (or resolves) once.
	if !slices.Equal(it.Needs, []string{"preflight", "integration-image"}) {
		t.Errorf("integration needs %v, want [preflight integration-image]: it takes the run's one integration image", it.Needs)
	}
	for _, name := range []string{"netfault", "fips", "contrib-dragonboat"} {
		if slices.Contains(job(name).Needs, "integration") {
			t.Errorf("%s needs integration; it runs beside it", name)
		}
	}
	if !slices.Contains(job("soak").Needs, "integration") {
		t.Errorf("soak no longer needs integration: a red integration run must not be soaked")
	}

	for _, s := range []string{"0", "1"} {
		if !slices.Contains(it.Strategy.Matrix.Shard, s) {
			t.Errorf("integration matrix shards %v lack package shard %s", it.Strategy.Matrix.Shard, s)
		}
	}
	legs := map[string]string{}
	incs := map[string]map[string]string{}
	for _, inc := range it.Strategy.Matrix.Include {
		legs[inc["shard"]] = inc["walsync"]
		incs[inc["shard"]] = inc
	}
	checkLinSplit(t, incs["walsync-lin-a"], incs["walsync-lin-b"])
	for leg, pkgs := range map[string]string{
		"walsync-lin-a": "./test/integration/linearizability/...",
		"walsync-lin-b": "./test/integration/linearizability/...",
		"walsync-e2e":   "./test/integration/e2e",
	} {
		if legs[leg] != pkgs {
			t.Errorf("integration matrix leg %s runs WAL-sync on %q, want %q", leg, legs[leg], pkgs)
		}
	}

	var run string
	var env map[string]string
	for _, st := range it.Steps {
		if st.Name == "make integration-test (integration image)" {
			run, env = st.Run, st.Env
		}
	}
	if run == "" {
		t.Fatal("integration has no `make integration-test (integration image)` step")
	}
	if env["WALSYNC_PKGS"] != "${{ matrix.walsync }}" {
		t.Errorf("the run step's WALSYNC_PKGS is %q, want the matrix value through env", env["WALSYNC_PKGS"])
	}
	if env["IT_RUN"] != "${{ matrix.walsync_run }}" || env["IT_SKIP"] != "${{ matrix.walsync_skip }}" {
		t.Errorf("the run step's IT_RUN/IT_SKIP are %q/%q, want the matrix walsync_run/walsync_skip through env", env["IT_RUN"], env["IT_SKIP"])
	}
	if !regexp.MustCompile(`(?m)^\s*make integration-test-walsync .*IT_RUN="\$IT_RUN" IT_SKIP="\$IT_SKIP"`).MatchString(run) {
		t.Error(`the WAL-sync legs do not pass IT_RUN="$IT_RUN" IT_SKIP="$IT_SKIP" to make integration-test-walsync`)
	}
	if !regexp.MustCompile(`(?m)^\s*make integration-test-walsync .*IT_PKGS="\$WALSYNC_PKGS"`).MatchString(run) {
		t.Error("the WAL-sync legs do not run make integration-test-walsync on $WALSYNC_PKGS")
	}
	shardCall := regexp.MustCompile(`(?m)^\s*make integration-test .*$`).FindString(run)
	if !strings.Contains(shardCall, "IT_WALSYNC=0") {
		t.Errorf("the package shards' make integration-test call %q lacks IT_WALSYNC=0", strings.TrimSpace(shardCall))
	}

	mk := readRepoFile(t, makefilePath)
	if !regexp.MustCompile(`(?m)^IT_WALSYNC \?= 1$`).MatchString(mk) {
		t.Error("the Makefile has no `IT_WALSYNC ?= 1` default")
	}
	if !strings.Contains(mk, "$(if $(filter 1,$(IT_WALSYNC)),if [ $$status -eq 0 ]; then :; $(IT_WALSYNC_RUN) fi;)") {
		t.Error("integration-test does not gate IT_WALSYNC_RUN on IT_WALSYNC")
	}
	if !strings.Contains(mk, "IT_WALSYNC_FILTER = $(if $(strip $(IT_RUN)), -run '$(IT_RUN)')$(if $(strip $(IT_SKIP)), -skip '$(IT_SKIP)')") {
		t.Error("the Makefile's IT_WALSYNC_FILTER no longer turns IT_RUN/IT_SKIP into -run/-skip")
	}
	if !strings.Contains(mk, "$(IT_WALSYNC_COMPOSE)$(IT_WALSYNC_FILTER) $(IT_WALSYNC_LIN)") {
		t.Error("the linearizability WAL-sync pass does not apply IT_WALSYNC_FILTER")
	}
}

// linPkgDir is the package the walsync-lin-a and walsync-lin-b legs split.
const linPkgDir = "../integration/linearizability"

// checkLinSplit pins that the two linearizability WAL-sync legs partition the
// package's tests: leg a runs -run R, leg b runs -skip R with the same R, so
// every top-level test, a new one included, runs in exactly one leg. R must
// select some but not all of the package's tests, so neither leg is empty.
func checkLinSplit(t *testing.T, a, b map[string]string) {
	t.Helper()
	if a == nil || b == nil {
		t.Fatal("the integration matrix lacks the walsync-lin-a or walsync-lin-b leg")
	}
	re := a["walsync_run"]
	if re == "" || a["walsync_skip"] != "" {
		t.Fatalf("walsync-lin-a has walsync_run %q, walsync_skip %q: want a -run regex and no -skip", re, a["walsync_skip"])
	}
	if b["walsync_skip"] != re || b["walsync_run"] != "" {
		t.Fatalf("walsync-lin-b has walsync_skip %q, walsync_run %q: want -skip %q (leg a's regex) and no -run, so the legs are complements",
			b["walsync_skip"], b["walsync_run"], re)
	}
	if !strings.HasPrefix(re, "^") || strings.Contains(re, "/") {
		t.Fatalf("the split regex %q must be anchored with ^ and name top-level tests only (no /)", re)
	}
	rx, err := regexp.Compile(re)
	if err != nil {
		t.Fatalf("the split regex %q does not compile: %v", re, err)
	}

	entries, err := os.ReadDir(linPkgDir)
	if err != nil {
		t.Fatalf("read %s: %v", linPkgDir, err)
	}
	testFunc := regexp.MustCompile(`(?m)^func (Test\w*)\(t \*testing\.T\)`)
	var inA, inB []string
	for _, e := range entries {
		if e.IsDir() || !strings.HasSuffix(e.Name(), "_test.go") {
			continue
		}
		src := readRepoFile(t, filepath.Join(linPkgDir, e.Name()))
		for _, m := range testFunc.FindAllStringSubmatch(src, -1) {
			if rx.MatchString(m[1]) {
				inA = append(inA, m[1])
			} else {
				inB = append(inB, m[1])
			}
		}
	}
	if len(inA) == 0 || len(inB) == 0 {
		t.Errorf("the split regex %q leaves a leg empty: leg a %v, leg b %v", re, inA, inB)
	}
}
