package buildgates

import (
	"io/fs"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"

	"gopkg.in/yaml.v3"
)

// integrationPackageRoots are the trees IT_TEST_DIRS names; every directory
// under them holding a _test.go file is one integration package.
var integrationPackageRoots = []string{"test/integration", "test/clusterproof", "test/durable"}

// TestIntegrationShardsCoverEveryPackageOnce pins the integration job's
// package shards: the matrix lists exactly 0..IT_SHARDS-1, `make
// it-shard-packages` puts every integration package in exactly one of them
// and leaves none empty, and the three heaviest packages (e2e,
// linearizability, host) each run on a shard of their own, so no shard runs
// two of them back to back.
func TestIntegrationShardsCoverEveryPackageOnce(t *testing.T) {
	var wf struct {
		Env  map[string]string             `yaml:"env"`
		Jobs map[string]integrationLegsJob `yaml:"jobs"`
	}
	if err := yaml.Unmarshal([]byte(readRepoFile(t, ciWorkflowPath)), &wf); err != nil {
		t.Fatalf("%s does not parse: %v", ciWorkflowPath, err)
	}
	n, err := strconv.Atoi(wf.Env["IT_SHARDS"])
	if err != nil || n < 1 {
		t.Fatalf("%s env IT_SHARDS = %q, want a positive number", ciWorkflowPath, wf.Env["IT_SHARDS"])
	}
	it, ok := wf.Jobs["integration"]
	if !ok {
		t.Fatalf("%s has no integration job", ciWorkflowPath)
	}
	want := make([]string, n)
	for i := range want {
		want[i] = strconv.Itoa(i)
	}
	if !slices.Equal(it.Strategy.Matrix.Shard, want) {
		t.Errorf("integration matrix shards %v, want %v (0..IT_SHARDS-1)", it.Strategy.Matrix.Shard, want)
	}

	var pkgs []string
	for _, root := range integrationPackageRoots {
		err := filepath.WalkDir(filepath.Join(repoRoot, root), func(p string, d fs.DirEntry, err error) error {
			if err != nil {
				return err
			}
			if !d.IsDir() && strings.HasSuffix(p, "_test.go") {
				rel, err := filepath.Rel(repoRoot, filepath.Dir(p))
				if err != nil {
					return err
				}
				if !slices.Contains(pkgs, rel) {
					pkgs = append(pkgs, rel)
				}
			}
			return nil
		})
		if err != nil {
			t.Fatalf("walking %s: %v", root, err)
		}
	}
	if len(pkgs) == 0 {
		t.Fatal("found no integration packages")
	}

	shardOf := map[string]int{}
	for s := 0; s < n; s++ {
		cmd := exec.CommandContext(t.Context(), "make", "-s", "--no-print-directory", "it-shard-packages",
			"SHARD="+strconv.Itoa(s), "SHARDS="+strconv.Itoa(n))
		cmd.Dir = repoRoot
		out, err := cmd.CombinedOutput()
		if err != nil {
			t.Fatalf("make it-shard-packages SHARD=%d SHARDS=%d: %v\n%s", s, n, err, out)
		}
		lines := strings.Fields(string(out))
		if len(lines) == 0 {
			t.Errorf("integration shard %d of %d holds no package", s, n)
		}
		for _, l := range lines {
			p := filepath.Clean(l)
			if prev, dup := shardOf[p]; dup {
				t.Errorf("integration package %s is in shards %d and %d", p, prev, s)
			}
			shardOf[p] = s
		}
	}
	for _, p := range pkgs {
		if _, ok := shardOf[p]; !ok {
			t.Errorf("integration package %s is in no shard", p)
		}
	}
	for p := range shardOf {
		if !slices.Contains(pkgs, p) {
			t.Errorf("shard package %s is not an integration package", p)
		}
	}

	heavy := []string{"test/integration/e2e", "test/integration/linearizability", "test/integration/host"}
	if n >= len(heavy) {
		seen := map[int]string{}
		for _, p := range heavy {
			s, ok := shardOf[p]
			if !ok {
				continue
			}
			if other, clash := seen[s]; clash {
				t.Errorf("heavy integration packages %s and %s share shard %d of %d", other, p, s, n)
			}
			seen[s] = p
		}
	} else {
		t.Errorf("IT_SHARDS = %d, below the %d heavy integration packages that need a shard each", n, len(heavy))
	}
}
