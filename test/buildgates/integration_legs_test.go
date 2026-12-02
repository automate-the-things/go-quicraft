package buildgates

import (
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
	if !slices.Equal(it.Needs, []string{"preflight"}) {
		t.Errorf("integration needs %v, want [preflight]: it builds its image itself", it.Needs)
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
	for _, inc := range it.Strategy.Matrix.Include {
		legs[inc["shard"]] = inc["walsync"]
	}
	for leg, pkgs := range map[string]string{
		"walsync-lin": "./test/integration/linearizability/...",
		"walsync-e2e": "./test/integration/e2e",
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
}
