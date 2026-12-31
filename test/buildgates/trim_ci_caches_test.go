// Copyright 2026 Jeremy Hahn
// SPDX-License-Identifier: Apache-2.0

package buildgates

import (
	"slices"
	"strings"
	"testing"
)

// TestTrimCICaches runs scripts/trim-ci-caches.sh with a stub docker that
// holds three cache volumes of the prefix, 20 GiB (mounted by a container),
// 10 GiB and 5 GiB, and a larger volume docker's substring filter also lists.
// With a 26 GiB bound, removing the 10 GiB volume is enough.
func TestTrimCICaches(t *testing.T) {
	const stub = `#!/bin/sh
case "$1 $2" in
"volume ls") cat "$STUB_DIR/volumes" ;;
"volume rm")
	printf '%s\n' "$3" >> "$STUB_DIR/removals"
	[ "$3" != "${STUB_FAIL:-}" ] ;;
"ps -aq") [ "$4" != "volume=ci-cache-used" ] || echo 0123456789ab ;;
"run --rm")
	for a in "$@"; do
		case $a in *:/c:ro) printf '%s\t/c\n' "$(cat "$STUB_DIR/${a%:/c:ro}")" ;; esac
	done ;;
*) exit 9 ;;
esac
`
	files := map[string]string{
		"volumes":          "other-ci-cache-x\nci-cache-small\nci-cache-used\nci-cache-large\n",
		"other-ci-cache-x": "41943040",
		"ci-cache-used":    "20971520",
		"ci-cache-large":   "10485760",
		"ci-cache-small":   "5242880",
	}
	for _, tc := range []struct {
		name     string
		env      []string
		removals []string // every "docker volume rm", in order
		output   []string
	}{
		{
			"largest unused volume", nil,
			[]string{"ci-cache-large"},
			[]string{"keep  ci-cache-used ", "trim  ci-cache-large ", "trim: 1 volume(s), 25 GiB left"},
		},
		{
			"failed removal", []string{"STUB_FAIL=ci-cache-large"},
			[]string{"ci-cache-large", "ci-cache-small"},
			[]string{"warn  ci-cache-large not removed", "trim  ci-cache-small ", "trim: 1 volume(s), 30 GiB left"},
		},
		{
			"dry run", []string{"REAP_DRY_RUN=1"},
			nil,
			[]string{"dry   docker volume rm ci-cache-large "},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := stubbedScript{
				shell: "bash", script: "trim-ci-caches.sh", name: "docker", stub: stub,
				files: files, env: tc.env, args: []string{"ci-", "example/toolchain:tag", "26"},
			}.run(t)
			if r.code != 0 {
				t.Fatalf("exit %d\n%s%s", r.code, r.stdout, r.stderr)
			}
			if got := r.lines(t, "removals"); !slices.Equal(got, tc.removals) {
				t.Errorf("removed the volumes %q, want %q", got, tc.removals)
			}
			for _, want := range tc.output {
				if !strings.Contains(r.stdout, want) {
					t.Errorf("the output lacks %q:\n%s", want, r.stdout)
				}
			}
		})
	}
}
