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
	"path/filepath"
	"regexp"
	"strings"
	"testing"
)

var (
	setsPipefail = regexp.MustCompile(`(?m)^[ \t]*set[ \t][^#\n]*\bpipefail\b`)
	shellQuoted  = regexp.MustCompile(`'[^']*'|"(?:[^"\\]|\\.)*"`)
	shellComment = regexp.MustCompile(`(?:^|\s)#.*`)
	// pipedGrep captures the arguments of a grep that reads a pipe.
	pipedGrep = regexp.MustCompile(`(?:^|[^|])\|&?\s*(?:command\s+|\w+=\S*\s+)*(?:\S*/)?[ef]?grep((?:\s[^|;&)]*)?)`)
	// quietOption is q in a group of short options, before any option that
	// takes the rest of the group as its value (-eq searches for "q").
	quietOption = regexp.MustCompile(`^(?:-[^-efmABCdD]*q.*|--quiet|--silent)$`)
)

// TestScripts_NoQuietGrepAfterPipe: under pipefail an early exit of grep fails the pipe.
// grep -q exits at its first match; a writer that still has lines to print
// then dies of SIGPIPE, the pipe's status is 141, and the script takes the
// match for no match. A here-string (grep -q ... <<<"$x") has no such writer.
func TestScripts_NoQuietGrepAfterPipe(t *testing.T) {
	scripts, err := filepath.Glob(filepath.Join(repoRoot, "scripts", "*.sh"))
	if err != nil {
		t.Fatal(err)
	}
	checked := 0
	for _, path := range scripts {
		src := readFile(t, path)
		if !setsPipefail.MatchString(src) {
			continue
		}
		checked++
		for _, n := range quietGrepLines(src) {
			t.Errorf("scripts/%s:%d pipes into a quiet grep under pipefail: use grep -q ... <<<\"$x\"",
				filepath.Base(path), n)
		}
	}
	if checked == 0 {
		t.Fatal("no script that sets pipefail was checked")
	}
}

// quietGrepLines returns the 1-based number of the first line of each command
// in src that pipes into a quiet grep. A line that ends in a backslash or a
// pipe continues on the next one.
func quietGrepLines(src string) []int {
	var found []int
	command, start := "", 0
	for i, line := range strings.Split(src, "\n") {
		line = strings.TrimSpace(line)
		if strings.HasPrefix(line, "#") {
			continue
		}
		if command == "" {
			start = i + 1
		}
		command += line
		if joined, ok := strings.CutSuffix(command, `\`); ok {
			command = joined + " "
			continue
		}
		if strings.HasSuffix(command, "|") && !strings.HasSuffix(command, "||") {
			continue
		}
		if pipesIntoQuietGrep(command) {
			found = append(found, start)
		}
		command = ""
	}
	return found
}

// pipesIntoQuietGrep reports whether a shell command pipes into a grep that
// has the q option. Quoted text is not read as shell, except a double-quoted
// string that holds a command substitution.
func pipesIntoQuietGrep(command string) bool {
	command = shellQuoted.ReplaceAllStringFunc(command, func(q string) string {
		if q[0] == '"' && (strings.Contains(q, "$(") || strings.Contains(q, "`")) {
			return q
		}
		return "Q"
	})
	command = shellComment.ReplaceAllString(command, "")
	for _, m := range pipedGrep.FindAllStringSubmatch(command, -1) {
		for _, arg := range strings.Fields(m[1]) {
			if arg == "--" {
				break
			}
			if quietOption.MatchString(arg) {
				return true
			}
		}
	}
	return false
}

// TestScripts_QuietGrepMatcher pins what the matcher reports.
func TestScripts_QuietGrepMatcher(t *testing.T) {
	for _, tc := range []struct {
		src  string
		want bool
	}{
		{`printf '%s\n' "$x" | grep -q -F -e "$y"`, true},
		{`if ! printf '%s' "$1" | grep -qE '^0+$'; then`, true},
		{`cmd | grep -Fxq -- "$y"`, true},
		{`cmd | grep -F -x -q "$y"`, true},
		{`cmd | grep -E "a|b" -q`, true},
		{`cmd | grep --quiet x`, true},
		{`cmd | grep --silent x`, true},
		{`cmd |grep -q x`, true},
		{`cmd |& egrep -q x`, true},
		{`cmd | LC_ALL=C grep -q x`, true},
		{`cmd | sort | grep -q x`, true},
		{`a || cmd | grep -q x`, true},
		{`x="$(cmd | grep -q y && echo 1)"`, true},
		{"cmd |\n\tgrep -q x", true},
		{"cmd \\\n\t| grep -F \\\n\t-q x", true},

		{`grep -q -F -e "$y" <<<"$x"`, false},
		{`grep -q x file || exit 1`, false},
		{`cmd || grep -q x file`, false},
		{"cmd ||\n\tgrep -q x file", false},
		{`cmd | grep x >/dev/null`, false},
		{`cmd | grep -c . || true`, false},
		{`cmd | grep -eq`, false},
		{`cmd | grep -- -q`, false},
		{`cmd | grep x; grep -q y file`, false},
		{`cmd | sort -q`, false},
		{`# cmd | grep -q x`, false},
		{`cmd # not | grep -q x`, false},
		{`echo 'cmd | grep -q x'`, false},
	} {
		if got := len(quietGrepLines(tc.src)) > 0; got != tc.want {
			t.Errorf("%q: reported = %v, want %v", tc.src, got, tc.want)
		}
	}
	if got := quietGrepLines("a\n# b\ncmd |\n grep -q x\nd | grep -q y\n"); len(got) != 2 || got[0] != 3 || got[1] != 5 {
		t.Errorf("reported lines %v, want [3 5]", got)
	}
}
