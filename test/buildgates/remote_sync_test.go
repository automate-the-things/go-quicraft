package buildgates

import (
	"errors"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
)

// remoteFakeSSH logs the command it is given and runs it on this machine, as
// rsync's transport too. HOME and PATH are the fake remote host's, so no real
// go, curl or ssh-keyscan is reached.
const remoteFakeSSH = `#!/bin/sh
while [ "$1" = -o ]; do shift 2; done
shift
printf '%s\n' "$*" >>"$FAKE_SSH_LOG"
unset MAKEFLAGS MFLAGS MAKELEVEL MAKEOVERRIDES
HOME=$FAKE_REMOTE_HOME PATH=$FAKE_REMOTE_PATH exec sh -c "$*"
`

// remoteFakeGo fails the call that names FAKE_FAIL.
const remoteFakeGo = `#!/bin/sh
case "$*" in *"$FAKE_FAIL"*) exit 1 ;; esac
`

// remoteFakeCurl writes an install script to the -o file or stdout. FAKE_FAIL
// names the step that fails: the download or the script it delivers.
const remoteFakeCurl = `#!/bin/sh
[ "$FAKE_FAIL" != download ] || exit 22
out=/dev/stdout
while [ $# -gt 0 ]; do
	[ "$1" != -o ] || out=$2
	shift
done
if [ "$FAKE_FAIL" = installer ]; then echo 'exit 1'; else echo 'exit 0'; fi >"$out"
`

// remoteHost is a fake remote host on this machine.
type remoteHost struct {
	home, log string
	env       []string
}

// newRemoteHost makes a host whose PATH holds the named tools of this machine
// and the fake go, curl and ssh-keyscan.
func newRemoteHost(t *testing.T, tools ...string) remoteHost {
	t.Helper()
	requireTools(t, append([]string{"make", "git", "sh"}, tools...)...)
	home, localBin, remoteBin := t.TempDir(), t.TempDir(), t.TempDir()
	goMod := regexp.MustCompile(`(?m)^go (\S+)$`).FindStringSubmatch(imageTagGoMod)
	sdk := filepath.Join(home, "sdk", "go"+goMod[1], "bin")
	if err := os.MkdirAll(sdk, 0o755); err != nil {
		t.Fatalf("create the fake go toolchain: %v", err)
	}
	writeFile(t, filepath.Join(sdk, "go"), remoteFakeGo, 0o755)
	writeFile(t, filepath.Join(remoteBin, "curl"), remoteFakeCurl, 0o755)
	writeFile(t, filepath.Join(remoteBin, "ssh-keyscan"), "#!/bin/sh\n", 0o755)
	writeFile(t, filepath.Join(localBin, "ssh"), remoteFakeSSH, 0o755)
	for _, tool := range append([]string{"sh"}, tools...) {
		p, err := exec.LookPath(tool)
		if err != nil {
			t.Fatalf("find %s: %v", tool, err)
		}
		if err := os.Symlink(p, filepath.Join(remoteBin, tool)); err != nil {
			t.Fatalf("link %s: %v", tool, err)
		}
	}
	h := remoteHost{home: home, log: filepath.Join(home, "ssh.log")}
	h.env = []string{
		"PATH=" + localBin + string(os.PathListSeparator) + os.Getenv("PATH"),
		"FAKE_SSH_LOG=" + h.log, "FAKE_REMOTE_HOME=" + home, "FAKE_REMOTE_PATH=" + remoteBin,
		"FAKE_FAIL=nothing", "RSYNC_RSH=ssh", "TMPDIR=" + t.TempDir(),
		"GIT_CEILING_DIRECTORIES=" + filepath.Dir(home),
	}
	return h
}

// TestRemoteSync_SendsTheDevcontainer: the remote integration target builds
// from build/docker, and cannot compute the image tag without .git.
func TestRemoteSync_SendsTheDevcontainer(t *testing.T) {
	h := newRemoteHost(t, "make", "rsync", "mkdir", "echo", "awk", "date", "cut", "uname", "cksum", "cat", "sha256sum", "git")
	dir := newImageTagTree(t)
	for _, name := range []string{"build/coverage/cover.txt", "build/quicraft", "pkg/build/out.txt"} {
		p := filepath.Join(dir, filepath.FromSlash(name))
		if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
			t.Fatalf("create the directory of %s: %v", name, err)
		}
		writeFile(t, p, "output\n", 0o644)
	}
	remote := filepath.Join(h.home, "tree")
	const sum = "0123abcd"
	local := imageTagRun(t, dir, "make", "-s", "--no-print-directory", "it-image", "APK_INDEX_SUM="+sum)

	stdout, stderr, err := imageTagExec(t, dir, h.env, "make", "--no-print-directory", "remote-it-image",
		"REMOTE_HOST=host.example", "REMOTE_USER=", "REMOTE_WORKDIR="+remote, "APK_INDEX_SUM="+sum)
	if err != nil {
		t.Fatalf("make remote-it-image: %v\n%s%s", err, stdout, stderr)
	}
	if got := readFile(t, filepath.Join(remote, filepath.FromSlash(imageTagDockerfile))); got != "FROM scratch\n" {
		t.Errorf("the remote %s holds %q", imageTagDockerfile, got)
	}
	for _, name := range []string{"build/coverage", "build/quicraft", "pkg/build", ".git"} {
		if _, err := os.Lstat(filepath.Join(remote, filepath.FromSlash(name))); !errors.Is(err, fs.ErrNotExist) {
			t.Errorf("%s was sent to the remote host (stat error %v)", name, err)
		}
	}
	hash := strings.TrimPrefix(local, "go-quicraft-ci-it:")
	if log := readFile(t, h.log); !strings.Contains(log, "make it-image IT_TAG="+hash+" APK_INDEX_SUM="+sum+"\n") {
		t.Errorf("the remote make does not get the local tag %s:\n%s", hash, log)
	}
	if !strings.HasSuffix(stdout, local) {
		t.Errorf("the remote make does not print the local tag %s:\n%s", local, stdout)
	}
}

// TestRemoteTools_FailedInstallFails: a scanner that did not install leaves
// the host's old one, or none, in use.
func TestRemoteTools_FailedInstallFails(t *testing.T) {
	const ready = "remote tools ready"
	for _, tc := range []struct{ name, fail string }{
		{"every install succeeds", "nothing"},
		{"govulncheck", "install golang.org/x/vuln/"},
		{"gosec", "install github.com/securego/gosec/"},
		{"golangci-lint", "install github.com/golangci/"},
		{"trivy download", "download"},
		{"trivy installer", "installer"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newRemoteHost(t, "mktemp", "rm", "mkdir", "chmod", "sort")
			dir := newImageTagTree(t)
			stdout, stderr, err := imageTagExec(t, dir, append(h.env, "FAKE_FAIL="+tc.fail),
				"make", "--no-print-directory", "remote-tools",
				"REMOTE_HOST=host.example", "REMOTE_USER=", "FORGE_SSH_HOST=")
			wantOK := tc.fail == "nothing"
			if ok := err == nil; ok != wantOK {
				t.Errorf("make remote-tools: %v, want success %t\n%s%s", err, wantOK, stdout, stderr)
			}
			if got := strings.Contains(stdout, ready); got != wantOK {
				t.Errorf("%q printed: %t, want %t\n%s", ready, got, wantOK, stdout)
			}
		})
	}
}
