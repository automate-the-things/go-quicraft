package buildgates

import (
	"context"
	"os/exec"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
	"time"
)

// TestReleaseAllowedSignersVerifiesRC2 checks the trust anchor against the
// real tag object of v1.0.0-rc.2, the release make release-candidate's
// upgrade gate authenticates before it builds the next candidate's upgrade
// source (#1512). testdata/v1.0.0-rc.2.tag is the raw object
// (`git cat-file tag v1.0.0-rc.2`). The test splits it into payload and SSH
// signature and runs the verification the gate's git verify-tag runs: the
// allowed-signers lines naming the tagger's e-mail as a principal (the gate's
// awk filter), the git namespace, the tagger's e-mail as the identity. A
// tampered payload must not verify, so the check is not vacuous.
func TestReleaseAllowedSignersVerifiesRC2(t *testing.T) {
	requirePrivateWorkflowFile(t, ".release-allowed-signers")
	if _, err := exec.LookPath("ssh-keygen"); err != nil {
		t.Skipf("ssh-keygen not available: %v", err)
	}
	raw := readFile(t, filepath.Join("testdata", "v1.0.0-rc.2.tag"))
	const begin = "-----BEGIN SSH SIGNATURE-----"
	i := strings.Index(raw, begin)
	if i < 0 {
		t.Fatal("testdata/v1.0.0-rc.2.tag carries no SSH signature")
	}
	payload, signature := raw[:i], raw[i:]
	m := regexp.MustCompile(`(?m)^tagger .* <([^>]+)> [0-9]+ [+-][0-9]{4}$`).FindStringSubmatch(payload)
	if m == nil {
		t.Fatalf("testdata/v1.0.0-rc.2.tag has no tagger line:\n%s", payload)
	}
	tagger := m[1]
	if !strings.Contains(payload, "\ntag v1.0.0-rc.2\n") || !strings.HasPrefix(payload, "object ") {
		t.Fatalf("testdata/v1.0.0-rc.2.tag is not the tag object of v1.0.0-rc.2:\n%s", payload)
	}

	// The gate's principal filter: field one, split on commas, holds the
	// tagger's e-mail exactly.
	var pinned []string
	for _, line := range strings.Split(readFile(t, filepath.Join(repoRoot, ".release-allowed-signers")), "\n") {
		trimmed := strings.TrimSpace(line)
		if trimmed == "" || strings.HasPrefix(trimmed, "#") {
			continue
		}
		for _, p := range strings.Split(strings.Fields(trimmed)[0], ",") {
			if p == tagger {
				pinned = append(pinned, line)
				break
			}
		}
	}
	if len(pinned) == 0 {
		t.Fatalf("the rc.2 tagger <%s> is not a principal in .release-allowed-signers: the upgrade gate refuses v1.0.0-rc.2", tagger)
	}
	dir := t.TempDir()
	signers := filepath.Join(dir, "pinned")
	writeFile(t, signers, strings.Join(pinned, "\n")+"\n", 0o644)
	sig := filepath.Join(dir, "tag.sig")
	writeFile(t, sig, signature, 0o644)

	verify := func(data string) ([]byte, error) {
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		cmd := exec.CommandContext(ctx, "ssh-keygen", "-Y", "verify", "-f", signers, "-I", tagger, "-n", "git", "-s", sig)
		cmd.Stdin = strings.NewReader(data)
		return cmd.CombinedOutput()
	}
	if out, err := verify(payload); err != nil {
		t.Errorf("v1.0.0-rc.2's tag signature does not verify against the .release-allowed-signers key for <%s>: %v\n%s", tagger, err, out)
	}
	if out, err := verify(strings.Replace(payload, "tag v1.0.0-rc.2\n", "tag v1.0.0-rc.3\n", 1)); err == nil {
		t.Errorf("a tampered rc.2 payload verified; the check is vacuous:\n%s", out)
	}
}
