// Copyright 2026 Jeremy Hahn
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package buildgates

import (
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"testing"
)

// runNancy runs `make nancy` with a go whose `list` prints listing and exits
// listExit, and a nancy that records its arguments and standard input. It
// returns what the scanner got; called is false when it never started.
func runNancy(t *testing.T, listing, listExit string) (args, stdin string, called bool, err error) {
	t.Helper()
	requireTools(t, "make", "sh", "cat")
	bin, rec := t.TempDir(), t.TempDir()
	writeFile(t, filepath.Join(bin, "go"), "#!/bin/sh\n[ \"$1\" = list ] || exit 0\n"+
		"printf '%s\\n' '"+listing+"'\nexit "+listExit+"\n", 0o755)
	writeFile(t, filepath.Join(bin, "nancy"), "#!/bin/sh\n"+
		"echo \"$*\" > '"+rec+"/args'\ncat > '"+rec+"/stdin'\n", 0o755)
	env := append(childMakeEnv(os.Environ(), "PATH"),
		"PATH="+bin+string(os.PathListSeparator)+os.Getenv("PATH"))
	out, errOut, err := runChildMake(t, repoRoot, env, "nancy")
	t.Logf("make nancy: %v\n%s%s", err, out, errOut)
	if _, statErr := os.Stat(filepath.Join(rec, "args")); errors.Is(statErr, fs.ErrNotExist) {
		return "", "", false, err
	}
	return readRepoFile(t, filepath.Join(rec, "args")), readRepoFile(t, filepath.Join(rec, "stdin")), true, err
}

// TestNancyFailsWhenTheModuleListingFails: a listing cut short by a failure
// must not reach the scanner, which would find nothing wrong in what is left
// of it and pass (#1202).
func TestNancyFailsWhenTheModuleListingFails(t *testing.T) {
	_, stdin, called, err := runNancy(t, `{"Path":"example.com/first"}`, "1")
	if err == nil {
		t.Error("make nancy passed with a failed module listing")
	}
	if called {
		t.Errorf("make nancy started the scanner after a failed module listing, with input %q", stdin)
	}
}

func TestNancyScansTheModuleListing(t *testing.T) {
	const listing = `{"Path":"example.com/first"}`
	args, stdin, called, err := runNancy(t, listing, "0")
	if err != nil || !called {
		t.Fatalf("make nancy: err %v, scanner started %v; want a scan that passes", err, called)
	}
	if want := "sleuth --quiet\n"; args != want {
		t.Errorf("nancy ran with %q, want %q", args, want)
	}
	if want := listing + "\n"; stdin != want {
		t.Errorf("nancy read %q on standard input, want the module listing %q", stdin, want)
	}
}
