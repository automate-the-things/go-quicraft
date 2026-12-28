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
	"fmt"
	"slices"
	"strings"
	"testing"
)

// TestFaultLinearizabilityKeepsSeedsOfPassingRuns pins the verbose flag of
// `make ci-fault-linearizability` (#1535). Without -v (or -json) `go test`
// in package-list mode prints only the ok line of a passing package, so a green run
// loses the netfault seed and history lines its cases t.Logf: the seeded run
// docs/SPEC.md (consensus-fault-evidence) requires would leave no seed behind.
func TestFaultLinearizabilityKeepsSeedsOfPassingRuns(t *testing.T) {
	recipe := strings.Join(makeRecipe(t, readRepoFile(t, makefilePath), "ci-fault-linearizability"), "\n")
	if err := faultSuiteVerbose(recipe); err != nil {
		t.Fatalf("ci-fault-linearizability: %v. A passing run hides the "+
			"netfault seeds it logs:\n%s", err, recipe)
	}
}

// faultSuiteVerbose returns nil if recipe tests $(FAULT_LIN_PKGS) and each go
// test command that does has -v or -json among its own flags. The same word in
// another command, in a comment, or after -args, does not make the suite
// verbose. Only these two spellings count: -v=true or --v is refused.
func faultSuiteVerbose(recipe string) error {
	const goTest, pkgs = "$(GO) test ", "$(FAULT_LIN_PKGS)"
	runs := 0
	for _, command := range shellCommands(recipe) {
		_, args, ok := strings.Cut(command, goTest)
		if !ok || !strings.Contains(args, pkgs) {
			continue
		}
		runs++
		flags, _, _ := strings.Cut(args, " -args")
		if words := strings.Fields(flags); !slices.Contains(words, "-v") && !slices.Contains(words, "-json") {
			return fmt.Errorf("%q has neither -v nor -json", strings.TrimSpace(command))
		}
	}
	if runs == 0 {
		return fmt.Errorf("no go test command runs %s", pkgs)
	}
	return nil
}

// shellCommands splits recipe into its shell commands: at ;, &, | and the end
// of a line, but not inside quotes. It drops comments, as the shell does, and
// joins the lines of a command that a backslash continues. A backslash does not
// continue a comment.
func shellCommands(recipe string) []string {
	var commands []string
	var command strings.Builder
	end := func() {
		if strings.TrimSpace(command.String()) != "" {
			commands = append(commands, command.String())
		}
		command.Reset()
	}
	var quote byte    // the open quote, or 0
	wordStart := true // a # here begins a comment
	for i := 0; i < len(recipe); i++ {
		c := recipe[i]
		switch {
		case c == '\n':
			end()
			quote, wordStart = 0, true
		case c == '\\' && quote != '\'' && i+1 < len(recipe):
			i++
			if recipe[i] == '\n' {
				command.WriteByte(' ')
				wordStart = quote == 0
				continue
			}
			command.WriteByte(c)
			command.WriteByte(recipe[i])
			wordStart = false
		case quote != 0:
			if c == quote {
				quote = 0
			}
			command.WriteByte(c)
		case c == '\'' || c == '"':
			quote, wordStart = c, false
			command.WriteByte(c)
		case c == ';' || c == '&' || c == '|':
			end()
			wordStart = true
		case c == '#' && wordStart:
			for i+1 < len(recipe) && recipe[i+1] != '\n' {
				i++
			}
		default:
			command.WriteByte(c)
			wordStart = c == ' ' || c == '\t'
		}
	}
	end()
	return commands
}

// TestFaultSuiteVerbose pins which recipes faultSuiteVerbose accepts.
func TestFaultSuiteVerbose(t *testing.T) {
	for _, tc := range []struct {
		name, recipe string
		want         bool
	}{
		{"-v", "$(GO) test -v -race $(FAULT_LIN_PKGS)", true},
		{"-json", "$(GO) test -json $(FAULT_LIN_PKGS)", true},
		{"-v on a continuation line", "$(GO) test -race \\\n-v $(FAULT_LIN_PKGS)", true},
		{"no flag", "$(GO) test -race $(FAULT_LIN_PKGS)", false},
		{"-v on the command before", "grep -v x file && $(GO) test $(FAULT_LIN_PKGS)", false},
		{"-v on the command after", "$(GO) test $(FAULT_LIN_PKGS); command -v go", false},
		{"-v behind a pipe", "$(GO) test $(FAULT_LIN_PKGS) | grep -v ok", false},
		{"-v on another recipe line", "$(GO) test $(FAULT_LIN_PKGS)\ncommand -v go", false},
		{"-v on another go test", "$(GO) test -v ./pkg/\n$(GO) test $(FAULT_LIN_PKGS)", false},
		{"-v after -args", "$(GO) test $(FAULT_LIN_PKGS) -args -v", false},
		{"one run of two without -v", "$(GO) test -v $(FAULT_LIN_PKGS)\n$(GO) test $(FAULT_LIN_PKGS)", false},
		{"-v only in a trailing comment", "$(GO) test -race $(FAULT_LIN_PKGS) # Restore -v to see seeds", false},
		{"-v only on a commented-out run", "# $(GO) test -v $(FAULT_LIN_PKGS)", false},
		{"commented-out run beside a run without -v", "# $(GO) test -v $(FAULT_LIN_PKGS)\n$(GO) test $(FAULT_LIN_PKGS)", false},
		{"-v on the line after a comment that ends in a backslash", "$(GO) test $(FAULT_LIN_PKGS) # seeds \\\n-v", false},
		{"-v before a trailing comment", "$(GO) test -v $(FAULT_LIN_PKGS) # keeps the seeds", true},
		{"# inside a word", "$(GO) test -run A#1 -v $(FAULT_LIN_PKGS)", true},
		{"separator inside quotes", "$(GO) test -v -run 'TestA|TestB' $(FAULT_LIN_PKGS)", true},
		{"separator inside quotes, no flag", "$(GO) test -run 'TestA|TestB' $(FAULT_LIN_PKGS)", false},
		{"-v=true", "$(GO) test -v=true $(FAULT_LIN_PKGS)", false},
		{"no run of the suite", "$(GO) test -v ./pkg/", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if err := faultSuiteVerbose(tc.recipe); (err == nil) != tc.want {
				t.Errorf("faultSuiteVerbose(%q) = %v, want accepted = %v", tc.recipe, err, tc.want)
			}
		})
	}
}
