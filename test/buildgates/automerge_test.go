package buildgates

import "testing"

// TestAutomergeHeldCI runs automerge.yml's held-CI handling (LOCAL
// go-quicraft): a hold label or a held ci.yml run refuses readiness, and
// restart-held waits for a run in progress before judging it held.
func TestAutomergeHeldCI(t *testing.T) {
	runTemplateTests(t, "testdata/automerge-held-tests.py")
}
