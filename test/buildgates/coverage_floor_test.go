package buildgates

import (
	"context"
	"fmt"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// TestCoverageFloorJudgesEachPackage runs scripts/check-coverage-packages.sh
// on written profiles (#1202): the floor holds for every package under the
// prefix by itself, so a well covered package cannot make up for another.
func TestCoverageFloorJudgesEachPackage(t *testing.T) {
	requireTools(t, "bash", "awk")
	const (
		mode   = "mode: atomic\n"
		full   = "example.com/m/pkg/full/a.go:1.1,2.2 900 1\n"
		low    = "example.com/m/pkg/low/a.go:1.1,2.2 80 1\nexample.com/m/pkg/low/a.go:3.1,4.2 20 0\n"
		edge   = "example.com/m/pkg/edge/a.go:1.1,2.2 91 1\nexample.com/m/pkg/edge/a.go:3.1,4.2 9 0\n"
		prefix = "example.com/m/pkg"
	)
	// parts is a package of 1000 statements of which n are covered.
	parts := func(n int) string {
		return fmt.Sprintf("example.com/m/pkg/parts/a.go:1.1,2.2 %d 1\nexample.com/m/pkg/parts/a.go:3.1,4.2 %d 0\n", n, 1000-n)
	}
	for _, tc := range []struct {
		name    string
		profile string
		missing bool // no profile file at all
		min     string
		prefix  string
		ok      bool
		want    string // a part of the output
		not     string // must not be in the output
	}{
		{name: "one package under the floor", profile: mode + full + low, min: "91",
			want: "80.0%  example.com/m/pkg/low (below 91%)", not: "example.com/m/pkg/full (below"},
		{name: "package exactly at the floor", profile: mode + full + edge, min: "91", ok: true,
			want: "all 2 packages at or above 91%"},
		{name: "missing profile", missing: true, min: "91", want: "is missing or empty"},
		{name: "empty profile", min: "91", want: "is missing or empty"},
		{name: "minimum that is not a number", profile: mode + full, min: "high",
			want: "minimum 'high' is not a number"},
		{name: "package outside the prefix", profile: mode + full + strings.ReplaceAll(low, "/pkg/low/", "/test/low/"),
			min: "91", prefix: prefix, ok: true, want: "all 1 packages at or above 91%"},
		{name: "sibling that shares the prefix's first bytes", profile: mode + full + strings.ReplaceAll(low, "/pkg/low/", "/pkgother/"),
			min: "91", prefix: prefix, ok: true, want: "all 1 packages at or above 91%"},
		{name: "package under the floor and the prefix", profile: mode + full + low, min: "91", prefix: prefix,
			want: "example.com/m/pkg/low (below 91%)"},
		{name: "minimum of one point", profile: mode + full, min: ".", want: "minimum '.' is not a number"},
		{name: "minimum of two points", profile: mode + full, min: "..", want: "minimum '..' is not a number"},
		{name: "minimum with two points", profile: mode + full, min: "1.2.3", want: "minimum '1.2.3' is not a number"},
		{name: "whole minimum", profile: mode + parts(900), min: "90", ok: true, want: "all 1 packages at or above 90%"},
		{name: "minimum with a fraction", profile: mode + parts(905), min: "90.5", ok: true,
			want: "all 1 packages at or above 90.5%"},
		{name: "package under the minimum's fraction", profile: mode + parts(904), min: "90.5", want: "(below 90.5%)"},
		// awk reads 90. as 90 and .5 as 0.5, so both are numbers here too.
		{name: "minimum that ends in a point", profile: mode + parts(900), min: "90.", ok: true,
			want: "all 1 packages at or above 90.%"},
		{name: "minimum that starts with a point", profile: mode + parts(4), min: ".5", want: "(below .5%)"},
		{name: "package a tenth under the floor", profile: mode + parts(799), min: "80",
			want: "79.9%  example.com/m/pkg/parts (below 80%)"},
		{name: "block listed twice, covered the second time", min: "50", ok: true, want: "50.0%  example.com/m/pkg/twice",
			profile: mode + "example.com/m/pkg/twice/a.go:1.1,2.2 50 0\nexample.com/m/pkg/twice/a.go:1.1,2.2 50 3\n" +
				"example.com/m/pkg/twice/a.go:3.1,4.2 50 0\n"},
		{name: "profile with only the mode line", profile: mode, min: "91", want: "no package under prefix"},
		{name: "no package under the prefix", profile: mode + full, min: "91", prefix: "example.com/m/other",
			want: "no package under prefix example.com/m/other"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			profile := filepath.Join(t.TempDir(), "cover.out")
			if !tc.missing {
				writeFile(t, profile, tc.profile, 0o644)
			}
			args := []string{filepath.Join(repoRoot, "scripts", "check-coverage-packages.sh"), profile, tc.min}
			if tc.prefix != "" {
				args = append(args, tc.prefix)
			}
			ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
			defer cancel()
			raw, err := exec.CommandContext(ctx, "bash", args...).CombinedOutput()
			out := string(raw)
			if ctx.Err() != nil {
				t.Fatalf("the coverage check did not finish within 30s\n%s", out)
			}
			if (err == nil) != tc.ok {
				t.Fatalf("coverage check result = %v, want success %v\n%s", err, tc.ok, out)
			}
			if !strings.Contains(out, tc.want) {
				t.Errorf("the output does not hold %q:\n%s", tc.want, out)
			}
			if tc.not != "" && strings.Contains(out, tc.not) {
				t.Errorf("the output holds %q:\n%s", tc.not, out)
			}
		})
	}
}
