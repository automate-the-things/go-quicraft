// Copyright 2026 Jeremy Hahn
// SPDX-License-Identifier: Apache-2.0

package buildgates

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"testing"
	"time"
)

const (
	trivyInstallStep = "Install Trivy (Gitea)"
	trivyInstallRun  = "scripts/install-trivy.sh /usr/local/bin"
	// trivyPipedInstall is the command the script replaced.
	trivyPipedInstall = "curl -sfL https://raw.githubusercontent.com/aquasecurity/trivy/main/contrib/install.sh | sh -s -- -b /usr/local/bin"
	trivyReleaseURL   = "https://github.com/aquasecurity/trivy/releases/download/"
)

// trivyArchive is a release archive whose trivy is body. The body
// TestInstallTrivy gives it leaves a file next to itself when it runs, which
// the installer must never make it do.
func trivyArchive(t *testing.T, body string) []byte {
	t.Helper()
	var buf bytes.Buffer
	gz := gzip.NewWriter(&buf)
	tw := tar.NewWriter(gz)
	for _, f := range []struct{ name, body string }{{"LICENSE", "license\n"}, {"trivy", body}} {
		if err := tw.WriteHeader(&tar.Header{Name: f.name, Mode: 0o600, Size: int64(len(f.body))}); err != nil {
			t.Fatal(err)
		}
		if _, err := tw.Write([]byte(f.body)); err != nil {
			t.Fatal(err)
		}
	}
	if err := tw.Close(); err != nil {
		t.Fatal(err)
	}
	if err := gz.Close(); err != nil {
		t.Fatal(err)
	}
	return buf.Bytes()
}

// trivyStubCurl serves the files of $STUB_SERVE by their base name and records
// each URL in $STUB_URLS.
const trivyStubCurl = `#!/bin/sh
case " $* " in *" --proto =https --tlsv1.2 "*) ;; *) echo "curl without https only: $*" >&2; exit 2 ;; esac
while [ $# -gt 1 ]; do
  if [ "$1" = -o ]; then out=$2; shift; fi
  shift
done
echo "$1" >> "$STUB_URLS"
[ -f "$STUB_SERVE/${1##*/}" ] || exit 22
cat "$STUB_SERVE/${1##*/}" > "$out"
`

// trivyInstall is one run of scripts/install-trivy.sh with a stub curl, which
// serves the files of served by their base name, and a stub uname.
type trivyInstall struct {
	platform string // what uname -s and uname -m print, "Linux x86_64" when empty
	served   map[string][]byte
	args     []string // after the install directory
	present  string   // a trivy already in the install directory
	stdin    bool     // send the script to `bash -s --`, as remote-tools does
}

type trivyInstallResult struct {
	out  string
	err  error
	dir  string   // the install directory
	urls []string // what curl was asked for
}

func (in trivyInstall) run(t *testing.T) trivyInstallResult {
	t.Helper()
	bin, serve, tmp := t.TempDir(), t.TempDir(), t.TempDir()
	urls := filepath.Join(t.TempDir(), "urls")
	res := trivyInstallResult{dir: filepath.Join(t.TempDir(), "bin")}
	if in.present != "" {
		if err := os.Mkdir(res.dir, 0o755); err != nil {
			t.Fatal(err)
		}
		writeFile(t, filepath.Join(res.dir, "trivy"), in.present, 0o755)
	}
	writeFile(t, filepath.Join(bin, "curl"), trivyStubCurl, 0o755)
	platform := in.platform
	if platform == "" {
		platform = "Linux x86_64"
	}
	system, machine, _ := strings.Cut(platform, " ")
	writeFile(t, filepath.Join(bin, "uname"), "#!/bin/sh\ncase \"$1\" in -s) echo "+system+" ;; -m) echo "+machine+" ;; *) exit 2 ;; esac\n", 0o755)
	for name, body := range in.served {
		writeFile(t, filepath.Join(serve, name), string(body), 0o644)
	}

	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	script, err := filepath.Abs(filepath.Join(repoRoot, "scripts", "install-trivy.sh"))
	if err != nil {
		t.Fatal(err)
	}
	// Run as the workflows do, so the file's mode and first line count.
	cmd := exec.CommandContext(ctx, script, append([]string{res.dir}, in.args...)...)
	if in.stdin {
		f, err := os.Open(script)
		if err != nil {
			t.Fatal(err)
		}
		defer f.Close()
		cmd = exec.CommandContext(ctx, "bash", append([]string{"-s", "--", res.dir}, in.args...)...)
		cmd.Stdin = f
	}
	cmd.Dir = t.TempDir()
	cmd.WaitDelay = 5 * time.Second
	cmd.Env = []string{
		"PATH=" + bin + string(os.PathListSeparator) + os.Getenv("PATH"),
		"TMPDIR=" + tmp, "STUB_SERVE=" + serve, "STUB_URLS=" + urls,
		"TRIVY_VERSION=v9.9.9", // the pin file wins over the environment
	}
	out, err := cmd.CombinedOutput()
	res.out, res.err = string(out), err
	if b, err := os.ReadFile(urls); err == nil {
		res.urls = strings.Fields(string(b))
	} else if !os.IsNotExist(err) {
		t.Fatal(err)
	}
	left, err := os.ReadDir(tmp)
	if err != nil {
		t.Fatal(err)
	}
	if len(left) != 0 {
		t.Errorf("the installer left %v in TMPDIR", left)
	}
	return res
}

// TestInstallTrivy runs scripts/install-trivy.sh without a network: it
// installs an archive that matches its published SHA-256, and nothing else.
func TestInstallTrivy(t *testing.T) {
	const (
		amd  = "trivy_1.2.3_Linux-64bit.tar.gz"
		arm  = "trivy_1.2.3_Linux-ARM64.tar.gz"
		sums = "trivy_1.2.3_checksums.txt"
		body = "#!/bin/sh\n: > \"$0.ran\"\n"
	)
	archive := trivyArchive(t, body)
	line := func(data []byte, name string) string {
		sum := sha256.Sum256(data)
		return hex.EncodeToString(sum[:]) + "  " + name + "\n"
	}
	other := line([]byte("other"), "trivy_1.2.3_Linux-32bit.tar.gz") + line([]byte("other"), amd+".sigstore.json")
	good := other + line(archive, amd) + line(archive, arm)
	served := func(name, checksums string) map[string][]byte {
		return map[string][]byte{name: archive, sums: []byte(checksums)}
	}

	for _, tc := range []struct {
		name    string
		in      trivyInstall
		archive string // the archive asked for, when the install succeeds
		want    string // the message, when it fails
	}{
		{name: "good archive", in: trivyInstall{served: served(amd, good), args: []string{"1.2.3"}}, archive: amd},
		{name: "leading v", in: trivyInstall{served: served(amd, good), args: []string{"v1.2.3"}}, archive: amd},
		{name: "aarch64", in: trivyInstall{platform: "Linux aarch64", served: served(arm, good), args: []string{"1.2.3"}}, archive: arm},
		{name: "arm64", in: trivyInstall{platform: "Linux arm64", served: served(arm, good), args: []string{"1.2.3"}}, archive: arm},

		{name: "on standard input", in: trivyInstall{served: served(amd, good), args: []string{"v1.2.3"}, stdin: true}, archive: amd},

		{name: "changed archive on standard input", in: trivyInstall{
			served: map[string][]byte{amd: trivyArchive(t, body+"# changed\n"), sums: []byte(good)}, args: []string{"1.2.3"}, stdin: true,
		}, want: "does not match its published SHA-256"},
		{name: "changed archive", in: trivyInstall{
			served: map[string][]byte{amd: trivyArchive(t, body+"# changed\n"), sums: []byte(good)}, args: []string{"1.2.3"},
		}, want: "does not match its published SHA-256"},
		{name: "no checksum line", in: trivyInstall{served: served(amd, other), args: []string{"1.2.3"}}, want: "has 0 lines for " + amd},
		{name: "two checksum lines", in: trivyInstall{served: served(amd, good+line(archive, amd)), args: []string{"1.2.3"}}, want: "has 2 lines for " + amd},
		{name: "malformed checksum", in: trivyInstall{served: served(amd, "abc  "+amd+"\n"), args: []string{"1.2.3"}}, want: "has no SHA-256 for " + amd},
		{name: "no archive to download", in: trivyInstall{served: map[string][]byte{sums: []byte(good)}, args: []string{"1.2.3"}}, want: "cannot download " + trivyReleaseURL + "v1.2.3/" + amd},
		{name: "no checksums to download", in: trivyInstall{served: map[string][]byte{amd: archive}, args: []string{"1.2.3"}}, want: "cannot download " + trivyReleaseURL + "v1.2.3/" + sums},
		{name: "another machine", in: trivyInstall{platform: "Linux riscv64", args: []string{"1.2.3"}}, want: "no pinned trivy for Linux/riscv64"},
		{name: "another system", in: trivyInstall{platform: "Darwin arm64", args: []string{"1.2.3"}}, want: "no pinned trivy for Darwin/arm64"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			res := tc.in.run(t)
			trivy := filepath.Join(res.dir, "trivy")
			if tc.want != "" {
				requireInstallRefused(t, res, tc.want)
				return
			}
			if res.err != nil {
				t.Fatalf("install failed: %v\n%s", res.err, res.out)
			}
			if got := readFile(t, trivy); got != body {
				t.Errorf("installed %q, want the archive's trivy", got)
			}
			if fi, err := os.Stat(trivy); err != nil || fi.Mode().Perm() != 0o755 {
				t.Errorf("installed trivy: %v, %v; want mode 0755", fi, err)
			}
			files, err := os.ReadDir(res.dir)
			if err != nil {
				t.Fatal(err)
			}
			if len(files) != 1 {
				t.Errorf("the install directory has %v, want only trivy, which has not run", files)
			}
			want := []string{trivyReleaseURL + "v1.2.3/" + tc.archive, trivyReleaseURL + "v1.2.3/" + sums}
			if !slices.Equal(res.urls, want) {
				t.Errorf("downloaded %q, want %q", res.urls, want)
			}
		})
	}

	for _, version := range []string{"", "v", "vv1.2.3", "1.2", "1.2.3.4", "1.2.3-rc.1", "latest", "1.2.3/../../x", "1.2.3\n", " 1.2.3"} {
		t.Run(fmt.Sprintf("version %q", version), func(t *testing.T) {
			res := trivyInstall{served: served(amd, good), args: []string{version}}.run(t)
			requireInstallRefused(t, res, "is not X.Y.Z")
			if len(res.urls) != 0 {
				t.Errorf("downloaded %q for a malformed version", res.urls)
			}
		})
	}

	t.Run("replaces a binary that is there", func(t *testing.T) {
		res := trivyInstall{served: served(amd, good), args: []string{"1.2.3"}, present: "old\n"}.run(t)
		if res.err != nil {
			t.Fatalf("install failed: %v\n%s", res.err, res.out)
		}
		if got := readFile(t, filepath.Join(res.dir, "trivy")); got != body {
			t.Errorf("trivy is %q after the install, want the archive's", got)
		}
	})

	t.Run("pinned version", func(t *testing.T) {
		pin := toolPinCopyValue(t, "TRIVY_VERSION")
		bare := strings.TrimPrefix(pin, "v")
		name := "trivy_" + bare + "_Linux-64bit.tar.gz"
		res := trivyInstall{served: map[string][]byte{
			name: archive, "trivy_" + bare + "_checksums.txt": []byte(line(archive, name)),
		}}.run(t)
		if res.err != nil {
			t.Fatalf("install failed: %v\n%s", res.err, res.out)
		}
		if want := trivyReleaseURL + "v" + bare + "/" + name; !slices.Contains(res.urls, want) {
			t.Errorf("downloaded %q, want %s", res.urls, want)
		}
	})
}

// requireInstallRefused checks that an install failed with want in its output
// and left no trivy.
func requireInstallRefused(t *testing.T, res trivyInstallResult, want string) {
	t.Helper()
	if res.err == nil {
		t.Errorf("the install passed, want it refused:\n%s", res.out)
	}
	if !strings.Contains(res.out, want) {
		t.Errorf("output %q does not say %q", res.out, want)
	}
	if _, err := os.Lstat(filepath.Join(res.dir, "trivy")); !os.IsNotExist(err) {
		t.Errorf("a refused install left trivy: %v", err)
	}
}

// TestTrivyInstallSteps holds the two workflow steps to the script, behind the
// checkout that brings it.
func TestTrivyInstallSteps(t *testing.T) {
	for _, name := range []string{"release-gates.yml", "nightly.yml"} {
		t.Run(name, func(t *testing.T) {
			checkedOut, found := false, false
			for _, step := range parseCallWorkflow(t, string(readWorkflow(t, name))).Jobs["trivy"].Steps {
				if strings.HasPrefix(step.Uses, "actions/checkout@") {
					checkedOut = true
				}
				if step.Name != trivyInstallStep {
					continue
				}
				found = true
				if !checkedOut {
					t.Errorf("step %q runs before the checkout", step.Name)
				}
				if got := strings.TrimSpace(step.Run); got != trivyInstallRun {
					t.Errorf("step %q runs %q, want %q", step.Name, got, trivyInstallRun)
				}
			}
			if !found {
				t.Errorf("job trivy has no step %q", trivyInstallStep)
			}
		})
	}
}

const (
	makeLocalTrivy = "\tscripts/install-trivy.sh $(TOOLS_BIN) $(TRIVY_VERSION)\n"
	// makeLocalTrivyOld and makeRemoteTrivyOld are the steps the script replaced.
	makeLocalTrivyOld = "\tcurl -sfL https://raw.githubusercontent.com/aquasecurity/trivy/$(TRIVY_VERSION)/contrib/install.sh \\\n" +
		"\t\t| sh -s -- -b $(TOOLS_BIN) $(TRIVY_VERSION)\n"
	makeRemoteTrivy    = `bash -s -- "$$HOME/go/bin" $(TRIVY_VERSION); }`
	makeRemoteTrivyOld = `( f="$$(mktemp)" && curl -sfL -o "$$f" ` +
		`https://raw.githubusercontent.com/aquasecurity/trivy/$(TRIVY_VERSION)/contrib/install.sh && ` +
		`sh "$$f" -b $$HOME/go/bin $(TRIVY_VERSION) >/dev/null; rc=$$?; rm -f "$$f"; exit $$rc ); }`
)

// makefileTrivyProblems says where a Makefile installs trivy other than through
// scripts/install-trivy.sh at the pinned version. It reads the text and what
// `make -n` prints for the two targets that install it.
func makefileTrivyProblems(t *testing.T, makefile string) []string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "Makefile")
	writeFile(t, path, makefile, 0o644)
	root, err := filepath.Abs(repoRoot)
	if err != nil {
		t.Fatal(err)
	}
	pin := toolPinCopyValue(t, "TRIVY_VERSION")
	var problems []string
	check := func(name, text string) {
		if strings.Contains(text, "contrib/install.sh") {
			problems = append(problems, name+" names contrib/install.sh")
		}
		if len(pipedDownloads(name, text)) != 0 {
			problems = append(problems, name+" pipes a download to a shell")
		}
	}
	check("Makefile", makefile)
	for _, target := range []struct {
		name string
		want []string
	}{
		{"install-trivy", []string{"scripts/install-trivy.sh " + filepath.Join(root, ".tools", "bin") + " " + pin + "\n"}},
		{"remote-tools", []string{`bash -s -- "$HOME/go/bin" ` + pin + ";", "' < scripts/install-trivy.sh\n"}},
	} {
		stdout, stderr, err := imageTagExec(t, root, nil, "make", "--no-print-directory", "-f", path, "-n",
			target.name, "REMOTE_HOST=host.example", "REMOTE_USER=", "FORGE_SSH_HOST=")
		if err != nil {
			t.Fatalf("make -n %s: %v\n%s%s", target.name, err, stdout, stderr)
		}
		check(target.name, stdout)
		for _, want := range target.want {
			if !strings.Contains(stdout, want) {
				problems = append(problems, fmt.Sprintf("%s does not run %q", target.name, want))
			}
		}
	}
	return problems
}

// TestMakefileInstallsTrivyThroughTheScript holds install-trivy and
// remote-tools to the script that checks the archive's SHA-256.
func TestMakefileInstallsTrivyThroughTheScript(t *testing.T) {
	requireTools(t, "make", "git")
	makefile := readFile(t, filepath.Join(repoRoot, "Makefile"))
	for _, problem := range makefileTrivyProblems(t, makefile) {
		t.Error(problem)
	}
	for _, tc := range []struct{ target, from, to string }{
		{"install-trivy", makeLocalTrivy, makeLocalTrivyOld},
		{"remote-tools", makeRemoteTrivy, makeRemoteTrivyOld},
	} {
		t.Run("old recipe of "+tc.target, func(t *testing.T) {
			got := makefileTrivyProblems(t, mustEdit(t, makefile, tc.from, tc.to))
			for _, want := range []string{"Makefile names contrib/install.sh", tc.target + " names contrib/install.sh"} {
				if !slices.Contains(got, want) {
					t.Errorf("reported %q, want %q among them", got, want)
				}
			}
		})
	}
}

// TestRemoteToolsInstallsTrivyThroughTheScript runs `make remote-tools` with a
// stub ssh that runs its command on this machine, in a temporary HOME.
func TestRemoteToolsInstallsTrivyThroughTheScript(t *testing.T) {
	const body = "#!/bin/sh\n"
	pin := toolPinCopyValue(t, "TRIVY_VERSION")
	bare := strings.TrimPrefix(pin, "v")
	name, sums := "trivy_"+bare+"_Linux-64bit.tar.gz", "trivy_"+bare+"_checksums.txt"
	archive := trivyArchive(t, body)
	sum := sha256.Sum256(archive)
	line := hex.EncodeToString(sum[:]) + "  " + name + "\n"

	for _, tc := range []struct {
		name      string
		archive   []byte
		present   bool // the host has a trivy
		wantErr   string
		downloads int
	}{
		{name: "installs", archive: archive, downloads: 2},
		{name: "host has one", present: true},
		{name: "changed archive", archive: trivyArchive(t, body+"# changed\n"), wantErr: "does not match its published SHA-256", downloads: 2},
		{name: "no archive", wantErr: "cannot download " + trivyReleaseURL + pin + "/" + name, downloads: 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newRemoteHost(t, "bash", "mktemp", "rm", "mkdir", "chmod", "sort", "cat", "tar", "gzip", "sha256sum", "install")
			dir := newImageTagTree(t)
			writeFile(t, filepath.Join(dir, "scripts", "install-trivy.sh"),
				readFile(t, filepath.Join(repoRoot, "scripts", "install-trivy.sh")), 0o755)
			serve, urls := t.TempDir(), filepath.Join(t.TempDir(), "urls")
			writeFile(t, filepath.Join(serve, sums), line, 0o644)
			if tc.archive != nil {
				writeFile(t, filepath.Join(serve, name), string(tc.archive), 0o644)
			}
			writeFile(t, urls, "", 0o644)
			writeFile(t, filepath.Join(h.remoteBin, "curl"), trivyStubCurl, 0o755)
			writeFile(t, filepath.Join(h.remoteBin, "uname"), "#!/bin/sh\n[ \"$1\" = -s ] && echo Linux || echo x86_64\n", 0o755)
			if tc.present {
				writeFile(t, filepath.Join(h.remoteBin, "trivy"), body, 0o755)
			}

			stdout, stderr, err := imageTagExec(t, dir, append(h.env, "STUB_SERVE="+serve, "STUB_URLS="+urls),
				"make", "--no-print-directory", "remote-tools", "REMOTE_HOST=host.example", "REMOTE_USER=", "FORGE_SSH_HOST=")
			if ok := err == nil; ok != (tc.wantErr == "") || !strings.Contains(stderr, tc.wantErr) {
				t.Errorf("make remote-tools: %v, want the error %q\n%s%s", err, tc.wantErr, stdout, stderr)
			}
			if got := strings.Contains(stdout, "remote tools ready"); got != (tc.wantErr == "") {
				t.Errorf("reported ready: %t\n%s", got, stdout)
			}
			if got := strings.Fields(readFile(t, urls)); len(got) != tc.downloads {
				t.Errorf("downloaded %q, want %d files", got, tc.downloads)
			}
			trivy := filepath.Join(h.home, "go", "bin", "trivy")
			if tc.wantErr != "" || tc.present {
				if _, err := os.Lstat(trivy); !os.IsNotExist(err) {
					t.Errorf("trivy was installed (stat error %v)", err)
				}
			} else if got := readFile(t, trivy); got != body {
				t.Errorf("installed %q, want the archive's trivy", got)
			}
		})
	}
}

// pipedDownload matches a curl or wget whose output a pipe takes to sh or bash,
// over continued lines too. `||` is no pipe.
var pipedDownload = regexp.MustCompile(
	`\b(?:curl|wget)\b(?:\\\n|[^\n])*?(?:[^|\n]|\n[ \t]*)\|&?(?:\s|\\\n)*` +
		`(?:(?:sudo|env|exec|command)\s+(?:-\S+\s+|\w+=\S*\s+)*)*(?:/\S*/)?(?:ba|da)?sh(?:[\s;)"'\x60]|$)`)

// pipedDownloads returns name:line for each download text pipes to a shell.
// A comment line runs nothing.
func pipedDownloads(name, text string) []string {
	var found []string
	for _, at := range pipedDownload.FindAllStringIndex(text, -1) {
		start := strings.LastIndex(text[:at[0]], "\n") + 1
		if strings.HasPrefix(strings.TrimSpace(text[start:at[0]]), "#") {
			continue
		}
		found = append(found, fmt.Sprintf("%s:%d", name, strings.Count(text[:at[0]], "\n")+1))
	}
	return found
}

// TestWorkflowsPipeNoDownloadToAShell reads every file of .github/workflows. A
// script that is piped to a shell runs before anything could check it.
func TestWorkflowsPipeNoDownloadToAShell(t *testing.T) {
	entries, err := os.ReadDir(workflowsDir)
	if err != nil {
		t.Fatal(err)
	}
	read := 0
	for _, e := range entries {
		if e.IsDir() {
			continue
		}
		read++
		for _, at := range pipedDownloads(e.Name(), readFile(t, filepath.Join(workflowsDir, e.Name()))) {
			t.Errorf("%s pipes a download to a shell; download a pinned file and check its SHA-256 first", at)
		}
	}
	if read == 0 {
		t.Fatal("no workflow was read")
	}

	for _, name := range []string{"release-gates.yml", "nightly.yml"} {
		t.Run("old line in "+name, func(t *testing.T) {
			doc := string(readWorkflow(t, name))
			line := strings.Count(doc[:strings.Index(doc, trivyInstallRun)+1], "\n") + 1
			got := pipedDownloads(name, mustEdit(t, doc, trivyInstallRun, trivyPipedInstall))
			if want := []string{fmt.Sprintf("%s:%d", name, line)}; !slices.Equal(got, want) {
				t.Errorf("reported %q, want %q", got, want)
			}
		})
	}

	for _, tc := range []struct {
		name, text string
		found      bool
	}{
		{"bash", "run: curl -s https://x.example/i | bash", true},
		{"wget", "run: wget -qO- https://x.example/i |sh -s -- -b bin", true},
		{"sudo", "run: curl https://x.example/i | sudo -E bash -", true},
		{"full path", "run: curl https://x.example/i | /bin/sh", true},
		{"through another command", "run: curl https://x.example/i | tee i | sh", true},
		{"continued line", "curl -s \\\n  https://x.example/i \\\n  | sh", true},
		{"pipe at the end of a line", "curl https://x.example/i |\n  sh", true},
		{"pipe on a folded line", "curl https://x.example/i\n  | sh", true},
		{"quoted", `sh -c "curl https://x.example/i | sh"`, true},
		{"to a file", "run: curl -o i https://x.example/i", false},
		{"to another command", "run: curl https://x.example/i | jq .sha", false},
		{"or", "run: curl -o i https://x.example/i || sh fallback.sh", false},
		{"another line", "curl -o i https://x.example/i\necho y | sh", false},
		{"comment", "  # curl https://x.example/i | sh", false},
		{"longer name", "run: curl https://x.example/i | sha256sum", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := pipedDownloads("a.yml", tc.text); (len(got) == 1) != tc.found || len(got) > 1 {
				t.Errorf("reported %q, want a report: %v", got, tc.found)
			}
		})
	}
}
