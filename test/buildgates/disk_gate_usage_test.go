// Copyright 2026 Jeremy Hahn
// SPDX-License-Identifier: Apache-2.0

package buildgates

import (
	"bytes"
	"context"
	"errors"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// runDiskGateArgs runs the disk gate in r with exactly args and returns its
// two outputs and its exit code.
func runDiskGateArgs(t *testing.T, r *diskGateRepo, args ...string) (stdout, stderr string, code int) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	cmd := exec.CommandContext(ctx, "bash", append([]string{diskGateScript}, args...)...)
	cmd.Dir = r.dir
	cmd.Env = diskGateEnv()
	cmd.WaitDelay = 5 * time.Second
	var out, errOut bytes.Buffer
	cmd.Stdout, cmd.Stderr = &out, &errOut
	err := cmd.Run()
	if ctx.Err() != nil {
		t.Fatalf("the disk gate did not end within a minute with %q\n%s%s", args, &out, &errOut)
	}
	var exit *exec.ExitError
	if errors.As(err, &exit) {
		code = exit.ExitCode()
	} else if err != nil {
		t.Fatalf("run the disk gate with %q: %v", args, err)
	}
	return out.String(), errOut.String(), code
}

// TestDiskGateUsageRefusals pins the exit codes of the disk gate's refusals:
// 2 for a call it cannot serve, which is no verdict on the layouts, and 1 for
// a discriminator --values cannot evaluate.
func TestDiskGateUsageRefusals(t *testing.T) {
	t.Parallel()
	r := newDiskGateRepo(t)
	if _, stderr, code := runDiskGateArgs(t, r, diskGateBaseline, "1.0.0"); code != 0 {
		t.Fatalf("the gate refuses the valid call the cases vary: exit %d\n%s", code, stderr)
	}
	for _, tc := range []struct {
		name string
		args []string
		want string
	}{
		{"no argument", nil, "usage: "},
		{"empty tag", []string{""}, "usage: "},
		{"three arguments", []string{diskGateBaseline, "1.0.0", "extra"}, "usage: "},
		{"unknown tag", []string{"v9.9.9", "1.0.0"}, "tag v9.9.9 does not exist"},
		{"malformed version", []string{diskGateBaseline, "1.0"}, "release version '1.0' is not X.Y.Z[-pre]"},
		{"no VERSION file", []string{diskGateBaseline}, "no release version given and no VERSION file"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, stderr, code := runDiskGateArgs(t, r, tc.args...)
			if code != 2 {
				t.Errorf("exit %d, want 2", code)
			}
			if !strings.Contains(stderr, tc.want) {
				t.Errorf("stderr lacks %q:\n%s", tc.want, stderr)
			}
		})
	}

	t.Run("discriminator without a value", func(t *testing.T) {
		// Every declaring file of the real table, so that the one changed
		// below is the only one --values cannot evaluate.
		table, stderr, code := runDiskGateArgs(t, r, "--discriminators")
		if code != 0 {
			t.Fatalf("--discriminators: exit %d\n%s", code, stderr)
		}
		for line := range strings.Lines(table) {
			f := strings.Fields(line)
			if len(f) != 3 {
				t.Fatalf("--discriminators printed %q", line)
			}
			r.write(f[1], readFile(t, filepath.Join(repoRoot, f[1])))
		}
		r.commit("declare every discriminator")
		if _, stderr, code := runDiskGateArgs(t, r, "--values"); code != 0 {
			t.Fatalf("--values with every discriminator declared: exit %d\n%s", code, stderr)
		}
		r.write("pkg/host_identity.go", "package quicraft\n\nconst hostIdentityMagic = iota\n")
		r.commit("a value the gate cannot evaluate")
		stdout, stderr, code := runDiskGateArgs(t, r, "--values")
		if code != 1 {
			t.Errorf("exit %d, want 1", code)
		}
		if want := "cannot evaluate hostIdentityMagic in pkg/host_identity.go at HEAD"; !strings.Contains(stderr, want) {
			t.Errorf("stderr lacks %q:\n%s", want, stderr)
		}
		if got, want := strings.Count(stdout, "\n"), strings.Count(table, "\n")-1; got != want || strings.Contains(stdout, "hostIdentityMagic") {
			t.Errorf("--values printed %d values, want the %d others:\n%s", got, want, stdout)
		}
	})
}
