package buildgates

import (
	"slices"
	"strings"
	"testing"
)

// TestClusterproofTargetRunsTheHarness holds `make test-clusterproof` to the
// crash harness (#1202): its files build only with the integration tag, so a
// run without the tag tests nothing, and the seed a failure prints reproduces
// the run only if CLUSTERPROOF_ARGS reaches the test binary.
func TestClusterproofTargetRunsTheHarness(t *testing.T) {
	requireTools(t, "make")
	for _, tc := range []struct {
		name, args string
		suffix     string // the end of the go test line
	}{
		{"without arguments", "", " ./test/clusterproof/..."},
		{"with a seed", "-clusterproof.seed=7", " ./test/clusterproof/... -args -clusterproof.seed=7"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			out := runMakeForPkgs(t, false, "-n", "test-clusterproof", "CLUSTERPROOF_ARGS="+tc.args)
			line := strings.TrimSpace(lineWith(t, out, "./test/clusterproof/..."))
			fields := strings.Fields(line)
			if len(fields) < 2 || fields[1] != "test" {
				t.Errorf("%q does not run go test", line)
			}
			if !slices.Contains(fields, "-tags=integration") {
				t.Errorf("%q does not set -tags=integration", line)
			}
			if !strings.HasSuffix(line, tc.suffix) {
				t.Errorf("%q does not end in %q", line, tc.suffix)
			}
		})
	}
}
