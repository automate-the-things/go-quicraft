package buildgates

import "testing"

// TestAutomergeLocalHoldAndTrainsOff runs automerge.yml's merge step against a
// fake forge: a ready PR carrying a HOLD_LABELS label is refused, trains off
// builds no train and reports a PR behind main, and land() drops a train whose
// PR is held.
func TestAutomergeLocalHoldAndTrainsOff(t *testing.T) {
	requirePrivateWorkflowFile(t, ".github/workflows/automerge.yml")
	runTemplateTests(t, "testdata/automerge-local-tests.py")
}
