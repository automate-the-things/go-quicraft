package main

import (
	"os"
	"path/filepath"
	"testing"
)

// TestParseGoModTool checks that tool lines and tool blocks parse into
// kindTool directives naming the tool package.
func TestParseGoModTool(t *testing.T) {
	cases := []struct {
		name  string
		gomod string
		want  []string
	}{
		{"one", "module example.com/t\n\ngo 1.24\n\ntool example.com/t/cmd/t\n\nrequire example.com/t v1.0.0\n", []string{"example.com/t/cmd/t"}},
		{"block", "module example.com/t\n\ngo 1.24\n\ntool (\n\texample.com/a/cmd/a\n\texample.com/b/cmd/b\n)\n", []string{"example.com/a/cmd/a", "example.com/b/cmd/b"}},
		{"none", "module example.com/t\n\ngo 1.24\n\nrequire example.com/t v1.0.0\n", nil},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			if err := os.WriteFile(filepath.Join(dir, "go.mod"), []byte(tc.gomod), 0o600); err != nil {
				t.Fatal(err)
			}
			directives, err := readGoMod(dir)
			if err != nil {
				t.Fatal(err)
			}
			var got []string
			for _, d := range directives {
				if d.Kind == kindTool {
					got = append(got, d.Path)
				}
				if d.Kind == kindRequire && d.Path != "example.com/t" {
					t.Errorf("tool line parsed as a require: %+v", d)
				}
			}
			assert.Equal(t, tc.want, got)
			assert.Equal(t, tc.want, toolPaths(directives))
		})
	}
}

// TestScanArgs checks the govulncheck arguments: a module scan without
// tools, a package scan of the tool packages with them.
func TestScanArgs(t *testing.T) {
	cases := []struct {
		name  string
		tags  string
		tools []string
		want  []string
	}{
		{"module", "", nil, []string{"-scan", "module", "-format", "json"}},
		{"module tags", "x,y", nil, []string{"-scan", "module", "-format", "json", "-tags", "x,y"}},
		{"tools", "", []string{"example.com/t/cmd/t"}, []string{"-scan", "package", "-format", "json", "example.com/t/cmd/t"}},
		{"tools tags", "x", []string{"a/cmd/a", "b/cmd/b"}, []string{"-scan", "package", "-format", "json", "-tags", "x", "a/cmd/a", "b/cmd/b"}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			assert.Equal(t, tc.want, scanArgs(tc.tags, tc.tools))
		})
	}
}
