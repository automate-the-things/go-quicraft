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
	"os/exec"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"testing"
)

var (
	licenceCheckScript = filepath.Join("..", "..", "scripts", "licence-check.sh")
	licenceAllowlist   = filepath.Join("..", "..", "docs", "licence-allowlist")
)

const mitLicenceText = `MIT License

Copyright (c) 2026 Example Author

Permission is hereby granted, free of charge, to any person obtaining a copy
of this software and associated documentation files (the "Software"), to deal
in the Software without restriction, including without limitation the rights
to use, copy, modify, merge, publish, distribute, sublicense, and/or sell
copies of the Software, and to permit persons to whom the Software is
furnished to do so, subject to the following conditions:

The above copyright notice and this permission notice shall be included in all
copies or substantial portions of the Software.

THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR
IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY,
FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL THE
AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER
LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING FROM,
OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS IN THE
SOFTWARE.
`

// zeroBSDLicenceText is 0BSD, a licence the allowlist does not hold.
const zeroBSDLicenceText = `BSD Zero Clause License

Copyright (c) 2026 Example Author

Permission to use, copy, modify, and/or distribute this software for any
purpose with or without fee is hereby granted.

THE SOFTWARE IS PROVIDED "AS IS" AND THE AUTHOR DISCLAIMS ALL WARRANTIES WITH
REGARD TO THIS SOFTWARE INCLUDING ALL IMPLIED WARRANTIES OF MERCHANTABILITY
AND FITNESS. IN NO EVENT SHALL THE AUTHOR BE LIABLE FOR ANY SPECIAL, DIRECT,
INDIRECT, OR CONSEQUENTIAL DAMAGES OR ANY DAMAGES WHATSOEVER RESULTING FROM
LOSS OF USE, DATA OR PROFITS, WHETHER IN AN ACTION OF CONTRACT, NEGLIGENCE OR
OTHER TORTIOUS ACTION, ARISING OUT OF OR IN CONNECTION WITH THE USE OR
PERFORMANCE OF THIS SOFTWARE.
`

// licenceFixture writes a module example.com/app whose one package imports
// example.com/dep, replaced by a local directory holding licence as its
// LICENSE file (none when licence is empty). With missing, the replacement
// directory does not exist. It returns the app module's directory.
func licenceFixture(t *testing.T, licence string, missing bool) string {
	t.Helper()
	root := t.TempDir()
	write := func(rel, body string) {
		t.Helper()
		p := filepath.Join(root, rel)
		if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(p, []byte(body), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	write("app/go.mod", "module example.com/app\n\ngo 1.22\n\n"+
		"require example.com/dep v0.0.0\n\nreplace example.com/dep => ../dep\n")
	write("app/app.go", "package app\n\nimport _ \"example.com/dep\"\n")
	if !missing {
		write("dep/go.mod", "module example.com/dep\n\ngo 1.22\n")
		write("dep/dep.go", "package dep\n")
		if licence != "" {
			write("dep/LICENSE", licence)
		}
	}
	return filepath.Join(root, "app")
}

// runLicenceCheck runs the check over the module dirs with the allowlist and
// returns its combined output and whether it passed.
func runLicenceCheck(t *testing.T, allowlist string, modules ...string) (string, bool) {
	t.Helper()
	tools, err := filepath.Abs(filepath.Join("..", "..", "tools", "gotestsum"))
	if err != nil {
		t.Fatal(err)
	}
	args := []string{licenceCheckScript, allowlist}
	args = append(args, modules...)
	cmd := exec.Command("sh", args...)
	cmd.Env = append(os.Environ(), "GOWORK=off", "LICENCE_TOOLS_MODULE="+tools)
	out, err := cmd.CombinedOutput()
	if err != nil {
		var exit *exec.ExitError
		if !errors.As(err, &exit) {
			t.Fatalf("running %s: %v\n%s", licenceCheckScript, err, out)
		}
	}
	return string(out), err == nil
}

// writeAllowlist writes the repository's allowlist followed by extra lines.
func writeAllowlist(t *testing.T, extra ...string) string {
	t.Helper()
	base, err := os.ReadFile(licenceAllowlist)
	if err != nil {
		t.Fatal(err)
	}
	p := filepath.Join(t.TempDir(), "allowlist")
	body := string(base) + strings.Join(extra, "\n") + "\n"
	if err := os.WriteFile(p, []byte(body), 0o644); err != nil {
		t.Fatal(err)
	}
	return p
}

func TestLicenceCheckAllowedLicencePasses(t *testing.T) {
	app := licenceFixture(t, mitLicenceText, false)
	out, ok := runLicenceCheck(t, licenceAllowlist, "shipped="+app)
	if !ok {
		t.Fatalf("an MIT dependency failed the check:\n%s", out)
	}
	if !strings.Contains(out, "every dependency's licence is allowed") {
		t.Fatalf("the check passed without saying so:\n%s", out)
	}
}

func TestLicenceCheckFailures(t *testing.T) {
	cases := []struct {
		name    string
		licence string
		missing bool
		want    []string
	}{
		{"unlisted licence", zeroBSDLicenceText, false, []string{"example.com/dep@", "licence '0BSD'", "build-test use"}},
		{"unknown licence", "", false, []string{"example.com/dep@", "licence 'NOASSERTION'", "no licence recognised"}},
		{"unreadable module", "", true, []string{"cannot list or read its dependencies"}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			app := licenceFixture(t, tc.licence, tc.missing)
			out, ok := runLicenceCheck(t, licenceAllowlist, "build-test="+app)
			if ok {
				t.Fatalf("the check passed:\n%s", out)
			}
			for _, w := range tc.want {
				if !strings.Contains(out, w) {
					t.Errorf("output lacks %q:\n%s", w, out)
				}
			}
		})
	}
}

func TestLicenceCheckExceptions(t *testing.T) {
	app := licenceFixture(t, zeroBSDLicenceText, false)
	full := "exception example.com/dep | 0BSD | shipped | example.com/app | fixture | owner ruling 1"
	t.Run("complete exception passes", func(t *testing.T) {
		out, ok := runLicenceCheck(t, writeAllowlist(t, full), "shipped="+app)
		if !ok {
			t.Fatalf("a complete exception did not allow the dependency:\n%s", out)
		}
	})
	t.Run("build-test exception does not cover shipped use", func(t *testing.T) {
		line := strings.Replace(full, "| shipped |", "| build-test |", 1)
		out, ok := runLicenceCheck(t, writeAllowlist(t, line), "shipped="+app)
		if ok {
			t.Fatalf("a build-test exception allowed shipped use:\n%s", out)
		}
	})
	bad := map[string]string{
		"no approval":    "exception example.com/dep | 0BSD | shipped | example.com/app | fixture",
		"empty reason":   "exception example.com/dep | 0BSD | shipped | example.com/app |  | owner ruling 1",
		"empty approval": "exception example.com/dep | 0BSD | shipped | example.com/app | fixture | ",
		"no reason":      "exception example.com/dep | 0BSD | shipped | example.com/app",
		"bad scope":      "exception example.com/dep | 0BSD | tests | example.com/app | fixture | owner ruling 1",
	}
	for name, line := range bad {
		t.Run(name, func(t *testing.T) {
			out, ok := runLicenceCheck(t, writeAllowlist(t, line), "shipped="+app)
			if ok {
				t.Fatalf("the check accepted %q:\n%s", line, out)
			}
			if !strings.Contains(out, "allowlist:") {
				t.Errorf("the failure does not name the allowlist line:\n%s", out)
			}
		})
	}
}

// TestLicenceCheckCoversEveryModule: make licence-check names every Go module
// in the repository, the shipped ones as shipped and the rest as build-test.
func TestLicenceCheckCoversEveryModule(t *testing.T) {
	root := filepath.Join("..", "..")
	var modules []string
	err := filepath.WalkDir(root, func(p string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() && (d.Name() == "testdata" || d.Name() == ".git" || d.Name() == "build") {
			return filepath.SkipDir
		}
		if d.Name() == "go.mod" {
			rel, err := filepath.Rel(root, filepath.Dir(p))
			if err != nil {
				return err
			}
			modules = append(modules, filepath.ToSlash(rel))
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	makefile, err := os.ReadFile(filepath.Join(root, "Makefile"))
	if err != nil {
		t.Fatal(err)
	}
	field := func(name string) []string {
		m := regexp.MustCompile(`(?m)^` + name + ` \?= (.*)$`).FindSubmatch(makefile)
		if m == nil {
			t.Fatalf("Makefile sets no %s", name)
		}
		return strings.Fields(string(m[1]))
	}
	shipped := field("LICENCE_CHECK_SHIPPED")
	if want := []string{".", "contrib/dragonboat"}; !slices.Equal(shipped, want) {
		t.Errorf("LICENCE_CHECK_SHIPPED = %v, want %v", shipped, want)
	}
	listed := append(slices.Clone(shipped), field("LICENCE_CHECK_BUILD_TEST")...)
	slices.Sort(listed)
	slices.Sort(modules)
	if !slices.Equal(listed, modules) {
		t.Errorf("make licence-check checks %v; the repository's modules are %v", listed, modules)
	}
}
