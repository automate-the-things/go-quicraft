package main

import (
	"strings"
	"testing"
)

// TestDecodeVulnsMultiFrameTrace: a finding belongs to the module of its first
// trace frame, not to a module further down the trace that requires it.
func TestDecodeVulnsMultiFrameTrace(t *testing.T) {
	stream := `{"config":{"scan_level":"module"}}
{"finding":{"osv":"GO-2026-0002","fixed_version":"v0.30.0","trace":[{"module":"golang.org/x/net","version":"v0.29.0"},{"module":"example.com/app"}]}}
`
	got, err := decodeVulns("d", strings.NewReader(stream))
	require.NoError(t, err)
	assert.Equal(t, map[string][]advisory{
		"golang.org/x/net@v0.29.0": {{ID: "GO-2026-0002", Fixed: "v0.30.0"}},
	}, got)
}

// dirVuln answers Scan from memory, keyed by module directory.
type dirVuln map[string]map[string][]advisory

func (d dirVuln) Scan(dir string) (map[string][]advisory, error) { return d[dir], nil }

// TestRunAccumulatesAcrossModules: a failure in the first module directory
// still decides the exit status when the directory after it passes.
func TestRunAccumulatesAcrossModules(t *testing.T) {
	t.Run("a vulnerable version in the first module", func(t *testing.T) {
		vuln := dirVuln{"testdata/fail": {"example.com/current@v1.4.0": {{ID: "GO-2026-0001", Fixed: "v1.4.1"}}}}
		code, _, stderr := runTools(t, toolset{vuln: vuln}, "-vuln", "testdata/fail", "testdata/pass")
		assert.Equal(t, exitVulnerable, code, stderr)
		assert.Contains(t, stderr, "testdata/fail: vulnerable: example.com/current v1.4.0: GO-2026-0001 (fixed in v1.4.1)")
		assert.NotContains(t, stderr, "testdata/pass: vulnerable")
	})
	t.Run("a lag in the first module", func(t *testing.T) {
		code, _, stderr := runTools(t, toolset{}, "testdata/fail", "testdata/pass")
		assert.Equal(t, exitUndocumented, code, stderr)
		assert.Contains(t, stderr, "example.com/behind v1.2.0 is behind latest v1.3.0")
	})
}

// TestVulnFixMixedNoFix: a version with one advisory that names a fix and one
// that names none has no fix to bump to, whichever advisory comes first.
func TestVulnFixMixedNoFix(t *testing.T) {
	fixable := advisory{ID: "GO-2026-0020", Fixed: "v1.1.0"}
	noFix := advisory{ID: "GO-2026-0021"}
	dir := t.TempDir()
	writeFile(t, dir, "go.mod", "module example.com/m\n\ngo 1.22\n\nrequire example.com/mixed v1.0.0\n")
	for name, advisories := range map[string][]advisory{
		"fix first":    {fixable, noFix},
		"no fix first": {noFix, fixable},
	} {
		t.Run(name, func(t *testing.T) {
			fixes, err := vulnFixes(fakeVuln{hits: map[string][]advisory{"example.com/mixed@v1.0.0": advisories}}, dir)
			require.NoError(t, err)
			assert.Empty(t, fixes)
		})
	}
}
