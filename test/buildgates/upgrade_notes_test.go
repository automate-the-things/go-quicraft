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
	"strings"
	"testing"
)

const upgradeNotesHeading = "## Upgrade notes by release"

// upgradeNoteProblem returns "" when the table under upgradeNotesHeading in
// doc has a row whose Target cell names version in bold and whose other two
// cells, the data directories and the changes, both say something. Otherwise
// it returns what is missing. A heading, or the version in another cell or
// section, does not count.
func upgradeNoteProblem(doc, version string) string {
	if version == "" {
		return "the version is empty"
	}
	inSection, seen := false, false
	for line := range strings.Lines(doc) {
		line = strings.TrimSpace(line)
		if strings.HasPrefix(line, "#") {
			inSection = line == upgradeNotesHeading
			seen = seen || inSection
			continue
		}
		if !inSection || !strings.HasPrefix(line, "|") {
			continue
		}
		cells := strings.SplitN(strings.Trim(line, "|"), "|", 3)
		if !strings.Contains(cells[0], "**"+version+"**") {
			continue
		}
		if len(cells) < 3 || strings.TrimSpace(cells[1]) == "" || strings.TrimSpace(cells[2]) == "" {
			return "the row for " + version + " has an empty cell"
		}
		return ""
	}
	if !seen {
		return "there is no section " + upgradeNotesHeading
	}
	return "the table under " + upgradeNotesHeading + " has no row for " + version
}

// TestCurrentReleaseHasAnUpgradeNote: the release VERSION names has its row in
// the upgrade notes (docs/SPEC.md compatibility). Only that release is
// checked, not the rows of earlier ones. The release commit changes VERSION
// and no document, so a release's row must be on main before its cut; without
// it this test fails on the release commit.
func TestCurrentReleaseHasAnUpgradeNote(t *testing.T) {
	version := strings.TrimSpace(readFile(t, filepath.Join(repoRoot, "VERSION")))
	const docPath = "docs/compatibility/user.md"
	if p := upgradeNoteProblem(readFile(t, filepath.Join(repoRoot, docPath)), version); p != "" {
		t.Errorf("%s: %s; add the release's upgrade note (docs/SPEC.md compatibility)", docPath, p)
	}

	const (
		head = "# Guide\n\n" + upgradeNotesHeading + "\n\n| Target | Data directories | What changes |\n|---|---|---|\n"
		row  = "| **2.1.0-rc.1** | carry over | nothing |\n"
	)
	for _, tc := range []struct{ name, doc, want string }{
		{"row", head + row, ""},
		{"row for two releases", head + "| **2.1.0-rc.0**, **2.1.0-rc.1** | carry over | fixes |\n", ""},
		{"no row", head + "| **2.0.0** | carry over | nothing |\n", "has no row for"},
		{"longer version", head + "| **2.1.0-rc.10** | carry over | nothing |\n", "has no row for"},
		{"heading only", head + "\n### 2.1.0-rc.1\n", "has no row for"},
		{"named in another cell", head + "| **2.2.0** | carry over from **2.1.0-rc.1** | nothing |\n", "has no row for"},
		{"row in another section", head + "\n## Downgrades\n\n" + row, "has no row for"},
		{"empty note", head + "| **2.1.0-rc.1** | carry over |  |\n", "has an empty cell"},
		{"no section", "# Guide\n\n" + row, "there is no section"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got := upgradeNoteProblem(tc.doc, "2.1.0-rc.1")
			if (tc.want == "") != (got == "") || !strings.Contains(got, tc.want) {
				t.Errorf("upgradeNoteProblem = %q, want %q", got, tc.want)
			}
		})
	}
}
