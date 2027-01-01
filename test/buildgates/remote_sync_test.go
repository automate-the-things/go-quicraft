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

// remoteFakeGo fails the call that names FAKE_FAIL. An install that succeeds
// leaves an executable in $HOME/go/bin, as the real one does.
const remoteFakeGo = `#!/bin/sh
case "$*" in *"$FAKE_FAIL"*) exit 1 ;; esac
[ "$1" = install ] || exit 0
name=${2##*/}
bin=$HOME/go/bin/${name%%@*}
mkdir -p "$HOME/go/bin" && : >"$bin" && chmod +x "$bin"
`

// remoteFakeCurl fails when FAKE_FAIL is download.
const remoteFakeCurl = `#!/bin/sh
[ "$FAKE_FAIL" != download ] || exit 22
`

// remoteFakeTrivyInstall stands in for scripts/install-trivy.sh. FAKE_FAIL
// names the step that fails: the download or the install after it.
const remoteFakeTrivyInstall = `set -e
curl
[ "$FAKE_FAIL" != installer ]
mkdir -p "$1" && : >"$1/trivy" && chmod +x "$1/trivy"
`

// remoteFakeRsync records its arguments, one per line, and sends nothing.
const remoteFakeRsync = `#!/bin/sh
printf '%s\n' "$@" >"$FAKE_RSYNC_LOG"
`

// remoteHost is a fake remote host on this machine. localBin and remoteBin
// lead the local PATH and are the remote one.
type remoteHost struct {
	home, log           string
	localBin, remoteBin string
	env                 []string
}

// newRemoteHost makes a host whose PATH holds sh, the named tools of this machine
// and the fake curl and ssh-keyscan. The fake go is in the host's
// $HOME/sdk/go<version>/bin, which the recipes put on PATH.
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
	h := remoteHost{home: home, log: filepath.Join(home, "ssh.log"), localBin: localBin, remoteBin: remoteBin}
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

// TestRemoteSync_HandsOverTheFilterAndTheTag checks the rsync arguments and the
// remote make line without a real rsync.
// Which files a filter lets through, TestRemoteSync_SendsTheDevcontainer and
// TestRemoteSyncSendsBuildDocker prove, with the real one.
func TestRemoteSync_HandsOverTheFilterAndTheTag(t *testing.T) {
	const sum = "0123abcd"
	for _, tc := range []struct {
		name, target string
		env, args    []string
		noGit        bool
		tag          string // the IT_TAG handed on; empty for the local hash
		goImage      string // the GO_IMAGE handed on; empty for none
	}{
		{name: "computed tag", target: "it-image"},
		{name: "tag on the command line", target: "it-image", args: []string{"IT_TAG=given"}, tag: "given"},
		{name: "tag in the environment", target: "it-image", env: []string{"IT_TAG=given"}, tag: "given"},
		{name: "empty tag in the environment", target: "it-image", env: []string{"IT_TAG="}},
		{name: "given tag without .git", target: "it-image", args: []string{"IT_TAG=given"}, noGit: true, tag: "given"},
		{name: "no tag without .git", target: "help", noGit: true},
		{name: "GO_IMAGE on the command line", target: "it-image", args: []string{"GO_IMAGE=example.com/go:other"}, goImage: "example.com/go:other"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newRemoteHost(t, "mkdir")
			rsyncLog := filepath.Join(h.home, "rsync.log")
			writeFile(t, filepath.Join(h.localBin, "rsync"), remoteFakeRsync, 0o755)
			writeFile(t, filepath.Join(h.remoteBin, "make"), "#!/bin/sh\n", 0o755)
			dir := newImageTagTree(t)
			want := "make " + tc.target
			switch {
			case tc.tag != "":
				want += " IT_TAG=" + tc.tag
			case !tc.noGit:
				vars := []string{"-s", "--no-print-directory", "it-image", "APK_INDEX_SUM=" + sum}
				if tc.goImage != "" {
					vars = append(vars, "GO_IMAGE="+tc.goImage)
				}
				local := imageTagRun(t, dir, "make", vars...)
				want += " IT_TAG=" + strings.TrimPrefix(local, "go-quicraft-ci-it:")
			}
			want += " APK_INDEX_SUM=" + sum
			if tc.goImage != "" {
				want += " GO_IMAGE=" + tc.goImage
			}
			if tc.noGit {
				if err := os.RemoveAll(filepath.Join(dir, ".git")); err != nil {
					t.Fatalf("remove the fixture's repository: %v", err)
				}
			}

			env := slices.Concat(h.env, []string{"FAKE_RSYNC_LOG=" + rsyncLog}, tc.env)
			args := append([]string{"--no-print-directory", "remote-" + tc.target, "REMOTE_HOST=host.example",
				"REMOTE_USER=", "REMOTE_WORKDIR=" + h.home + "/tree", "APK_INDEX_SUM=" + sum}, tc.args...)
			if stdout, stderr, err := imageTagExec(t, dir, env, "make", args...); err != nil {
				t.Fatalf("make remote-%s: %v\n%s%s", tc.target, err, stdout, stderr)
			}

			log := strings.TrimSpace(readFile(t, h.log))
			got := strings.Join(strings.Fields(log[strings.LastIndex(log, "&&")+len("&&"):]), " ")
			if got != want {
				t.Errorf("the remote command is %q, want %q", got, want)
			}
			checkRemoteFilter(t, strings.Split(strings.TrimSpace(readFile(t, rsyncLog)), "\n"), "host.example:"+h.home+"/tree/")
		})
	}
}

// checkRemoteFilter checks the rsync arguments: the first rule that matches a
// path wins, so build/docker must be included before build is excluded.
func checkRemoteFilter(t *testing.T, args []string, dest string) {
	t.Helper()
	var rules, buildRules []string
	for i := 0; i+1 < len(args); i++ {
		if args[i] != "--include" && args[i] != "--exclude" {
			continue
		}
		rule := args[i] + " " + args[i+1]
		rules = append(rules, rule)
		if strings.HasPrefix(strings.TrimPrefix(args[i+1], "/"), "build") {
			buildRules = append(buildRules, rule)
		}
	}
	want := []string{"--exclude build/coverage", "--include /build/", "--include /build/docker/", "--exclude /build/*", "--exclude build"}
	if !slices.Equal(buildRules, want) {
		t.Errorf("the rsync rules for build are %q, want %q", buildRules, want)
	}
	if !slices.Contains(rules, "--exclude .git") {
		t.Errorf("rsync does not exclude .git: %q", rules)
	}
	if !slices.Contains(args, "--delete") {
		t.Errorf("rsync does not get --delete, so the remote tree is no mirror: %q", args)
	}
	if n := len(args); n < 2 || args[n-2] != "./" || args[n-1] != dest {
		t.Errorf("rsync does not send ./ to %s: %q", dest, args)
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
			h := newRemoteHost(t, "bash", "mktemp", "rm", "mkdir", "chmod", "sort")
			dir := newImageTagTree(t)
			writeFile(t, filepath.Join(dir, "scripts", "install-trivy.sh"), remoteFakeTrivyInstall, 0o755)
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
