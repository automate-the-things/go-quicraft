// Copyright 2026 Jeremy Hahn
// SPDX-License-Identifier: Apache-2.0

package buildgates

import (
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"testing"
)

// diskGateScript is the release gate for the persisted disk layouts.
const diskGateScript = "scripts/check-disk-format.sh"

// diskGateHelper lists the compatibility tests the disk gate runs.
const diskGateHelper = "scripts/disk-compat-tests.go"

// diskGateCodec is the fixture package's production reader: Decode accepts
// bytes that start with "old" or "new".
const diskGateCodec = `package proto

import (
	"errors"
	"strings"
)

func Decode(b []byte) (string, error) {
	if s := string(b); strings.HasPrefix(s, "old") || strings.HasPrefix(s, "new") {
		return s, nil
	}
	return "", errors.New("unknown layout")
}
`

// Compatibility tests of the kept bytes, as the gate cases write them.
const (
	// readsKept feeds the kept bytes through Decode and checks the result.
	readsKept = `package proto

import (
	"os"
	"testing"
)

func TestDecodesPrevious(t *testing.T) {
	b, err := os.ReadFile("testdata/golden/entry.` + diskGateBaseline + `.bin")
	if err != nil {
		t.Fatal(err)
	}
	got, err := Decode(b)
	if err != nil {
		t.Fatal(err)
	}
	if got != "old bytes\x00\x01" {
		t.Fatalf("decoded %q", got)
	}
}
`
	// rejectsOldCodec is a production reader that no longer accepts the
	// kept bytes.
	rejectsOldCodec = `package proto

import (
	"errors"
	"strings"
)

func Decode(b []byte) (string, error) {
	if s := string(b); strings.HasPrefix(s, "new") {
		return s, nil
	}
	return "", errors.New("unknown layout")
}
`
	// commentOnly names the kept file in a comment only.
	commentOnly = "package proto\n\n// reads testdata/golden/entry." + diskGateBaseline + ".bin\n"
	// skipsKept names the kept file and Decode but skips.
	skipsKept = `package proto

import "testing"

func TestDecodesPrevious(t *testing.T) {
	t.Skip("later")
	_, _ = Decode([]byte("testdata/golden/entry.` + diskGateBaseline + `.bin"))
}
`
	// decodesInSubtest decodes and checks the kept bytes in a literally
	// named subtest.
	decodesInSubtest = `package proto

import (
	"os"
	"testing"
)

func TestDecodesPrevious(t *testing.T) {
	t.Run("old layout", func(t *testing.T) {
		b, err := os.ReadFile("testdata/golden/entry.` + diskGateBaseline + `.bin")
		if err != nil {
			t.Fatal(err)
		}
		got, err := Decode(b)
		if err != nil || got != "old bytes\x00\x01" {
			t.Fatalf("decoded %q, %v", got, err)
		}
	})
}
`
	// subtestSkipsKept decodes the kept bytes in a literally named subtest
	// that skips; the parent passes.
	subtestSkipsKept = `package proto

import (
	"os"
	"testing"
)

func TestDecodesPrevious(t *testing.T) {
	t.Run("old layout", func(t *testing.T) {
		t.Skip("later")
		b, _ := os.ReadFile("testdata/golden/entry.` + diskGateBaseline + `.bin")
		if _, err := Decode(b); err != nil {
			t.Fatal(err)
		}
	})
}
`

	// siblingShadowsKept starts, before the subtest that decodes the kept bytes
	// and skips, a passing sibling whose name testing reports the same way, so the
	// decoder runs as "old_layout#01" and the sibling's PASS line is the one named
	// "old_layout".
	siblingShadowsKept = `package proto

import (
	"os"
	"testing"
)

func TestDecodesPrevious(t *testing.T) {
	t.Run("old_layout", func(t *testing.T) {})
	t.Run("old layout", func(t *testing.T) {
		t.Skip("later")
		b, _ := os.ReadFile("testdata/golden/entry.` + diskGateBaseline + `.bin")
		if _, err := Decode(b); err != nil {
			t.Fatal(err)
		}
	})
}
`
	// tableSkipsKept names the kept file in a table and calls Decode in the
	// parent too; the subtest of the kept row skips and the parent passes.
	tableSkipsKept = `package proto

import (
	"os"
	"testing"
)

func TestDecodesPrevious(t *testing.T) {
	if _, err := Decode([]byte("new")); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct{ name, file string }{
		{"old layout", "testdata/golden/entry.` + diskGateBaseline + `.bin"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Skip("later")
			b, _ := os.ReadFile(tc.file)
			if _, err := Decode(b); err != nil {
				t.Fatal(err)
			}
		})
	}
}
`
	// flatShadowsNested starts, before the nested subtests "old", then
	// "layout", that decode the kept bytes and skip, a passing subtest whose
	// own name "old/layout" holds a '/': testing reports both as
	// "TestDecodesPrevious/old/layout", so the decoder runs as
	// "old/layout#01" and the flattened sibling's PASS line is the one named.
	flatShadowsNested = `package proto

import (
	"os"
	"testing"
)

func TestDecodesPrevious(t *testing.T) {
	t.Run("old/layout", func(t *testing.T) {})
	t.Run("old", func(t *testing.T) {
		t.Run("layout", func(t *testing.T) {
			t.Skip("later")
			b, _ := os.ReadFile("testdata/golden/entry.` + diskGateBaseline + `.bin")
			if _, err := Decode(b); err != nil {
				t.Fatal(err)
			}
		})
	})
}
`
	// nestedShadowsFlat starts, before the subtest "old layout/v1" that
	// decodes the kept bytes and skips, passing nested subtests "old_layout",
	// then "v1": testing reports both as "TestDecodesPrevious/old_layout/v1".
	nestedShadowsFlat = `package proto

import (
	"os"
	"testing"
)

func TestDecodesPrevious(t *testing.T) {
	t.Run("old_layout", func(t *testing.T) {
		t.Run("v1", func(t *testing.T) {})
	})
	t.Run("old layout/v1", func(t *testing.T) {
		t.Skip("later")
		b, _ := os.ReadFile("testdata/golden/entry.` + diskGateBaseline + `.bin")
		if _, err := Decode(b); err != nil {
			t.Fatal(err)
		}
	})
}
`
	// flatBesideNested decodes the kept bytes in the subtest "old/layout"
	// beside nested subtests "old", then "format", whose full names differ.
	flatBesideNested = `package proto

import (
	"os"
	"testing"
)

func TestDecodesPrevious(t *testing.T) {
	t.Run("old", func(t *testing.T) {
		t.Run("format", func(t *testing.T) {})
	})
	t.Run("old/layout", func(t *testing.T) {
		b, err := os.ReadFile("testdata/golden/entry.` + diskGateBaseline + `.bin")
		if err != nil {
			t.Fatal(err)
		}
		got, err := Decode(b)
		if err != nil || got != "old bytes\x00\x01" {
			t.Fatalf("decoded %q, %v", got, err)
		}
	})
}
`
	// generatedParentShadows starts two subtests "old", so testing reports
	// the second as "old#01" and its passing child as
	// "TestDecodesPrevious/old#01/layout", before the subtest
	// "old#01/layout" that decodes the kept bytes and skips: a generated
	// suffix on a parent name sits in the middle of the reported name.
	generatedParentShadows = `package proto

import (
	"os"
	"testing"
)

func TestDecodesPrevious(t *testing.T) {
	t.Run("old", func(t *testing.T) {})
	t.Run("old", func(t *testing.T) {
		t.Run("layout", func(t *testing.T) {})
	})
	t.Run("old#01/layout", func(t *testing.T) {
		t.Skip("later")
		b, _ := os.ReadFile("testdata/golden/entry.` + diskGateBaseline + `.bin")
		if _, err := Decode(b); err != nil {
			t.Fatal(err)
		}
	})
}
`

	// helperShadowsKept starts the passing "old" through a helper that calls
	// another helper, so the decoding "old" is reported as old#01.
	helperShadowsKept = `package proto

import (
	"os"
	"testing"
)

func runOld(t *testing.T) { startOld(t) }

func startOld(t *testing.T) {
	t.Run("old", func(t *testing.T) {})
}

func TestDecodesPrevious(t *testing.T) {
	runOld(t)
	t.Run("old", func(t *testing.T) {
		t.Skip("later")
		b, _ := os.ReadFile("testdata/golden/entry.` + diskGateBaseline + `.bin")
		if _, err := Decode(b); err != nil {
			t.Fatal(err)
		}
	})
}
`
	// closureShadowsKept starts the passing "old" under "A" through a local
	// closure written at the top of the test, so the decoding "A/old" is
	// reported as A/old#01.
	closureShadowsKept = `package proto

import (
	"os"
	"testing"
)

func TestDecodesPrevious(t *testing.T) {
	run := func(t *testing.T) { t.Run("old", func(t *testing.T) {}) }
	t.Run("A", func(t *testing.T) {
		run(t)
		t.Run("old", func(t *testing.T) {
			t.Skip("later")
			b, _ := os.ReadFile("testdata/golden/entry.` + diskGateBaseline + `.bin")
			if _, err := Decode(b); err != nil {
				t.Fatal(err)
			}
		})
	})
}
`
	// outerTShadowsKept starts the passing "old" inside "A" on the t of the
	// test, not of "A", so it is reported as "old" and the decoding "old"
	// is reported as old#01.
	outerTShadowsKept = `package proto

import (
	"os"
	"testing"
)

func TestDecodesPrevious(t *testing.T) {
	t.Run("A", func(t2 *testing.T) {
		t.Run("old", func(t *testing.T) {})
	})
	t.Run("old", func(t *testing.T) {
		t.Skip("later")
		b, _ := os.ReadFile("testdata/golden/entry.` + diskGateBaseline + `.bin")
		if _, err := Decode(b); err != nil {
			t.Fatal(err)
		}
	})
}
`
	// starterValueShadowsKept hands a helper that starts the passing "old"
	// as a value to another helper that calls it, so the decoding "old" is
	// reported as old#01.
	starterValueShadowsKept = `package proto

import (
	"os"
	"testing"
)

func each(t *testing.T, f func(*testing.T)) { f(t) }

func startOld(t *testing.T) {
	t.Run("old", func(t *testing.T) {})
}

func TestDecodesPrevious(t *testing.T) {
	each(t, startOld)
	t.Run("old", func(t *testing.T) {
		t.Skip("later")
		b, _ := os.ReadFile("testdata/golden/entry.` + diskGateBaseline + `.bin")
		if _, err := Decode(b); err != nil {
			t.Fatal(err)
		}
	})
}
`
	// computedShadowsKept starts the passing "old" inside a subtest of "A"
	// with a computed name, on the t of the test, so it is reported as "old"
	// and the decoding "old" is reported as old#01.
	computedShadowsKept = `package proto

import (
	"os"
	"testing"
)

func TestDecodesPrevious(t *testing.T) {
	t.Run("A", func(t2 *testing.T) {
		name := "computed"
		t2.Run(name, func(t3 *testing.T) {
			t.Run("old", func(t *testing.T) {})
		})
	})
	t.Run("old", func(t *testing.T) {
		t.Skip("later")
		b, _ := os.ReadFile("testdata/golden/entry.` + diskGateBaseline + `.bin")
		if _, err := Decode(b); err != nil {
			t.Fatal(err)
		}
	})
}
`
	// helperSubtestSkipsKept names the kept file and calls Decode in the
	// test itself, but hands the kept bytes to a helper that decodes them in
	// a subtest that skips, so the test passes without the decode.
	helperSubtestSkipsKept = `package proto

import (
	"os"
	"testing"
)

func checkOld(t *testing.T, b []byte) {
	t.Run("old", func(t *testing.T) {
		t.Skip("later")
		if _, err := Decode(b); err != nil {
			t.Fatal(err)
		}
	})
}

func TestDecodesPrevious(t *testing.T) {
	b, err := os.ReadFile("testdata/golden/entry.` + diskGateBaseline + `.bin")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := Decode(b); err != nil {
		t.Fatal(err)
	}
	checkOld(t, b)
}
`
	// aliasedTestingReadsKept decodes the kept bytes in a literally named
	// subtest of a file that imports package testing under another name: the
	// gate resolves the import by its path, not by the name testing.
	aliasedTestingReadsKept = `package proto

import (
	"os"
	tst "testing"
)

func TestDecodesPrevious(tt *tst.T) {
	tt.Run("old", func(t *tst.T) {
		b, err := os.ReadFile("testdata/golden/entry.` + diskGateBaseline + `.bin")
		if err != nil {
			t.Fatal(err)
		}
		if got, err := Decode(b); err != nil || got != "old bytes\x00\x01" {
			t.Fatalf("decoded %q, %v", got, err)
		}
	})
}
`
	// goldenLoaderReadsKept decodes the kept bytes in a literally named
	// subtest that loads them through the shared fixture loader
	// pkg/internal/golden, which is handed the subtest's t.
	goldenLoaderReadsKept = `package proto

import (
	"testing"

	"example.invalid/diskgate/pkg/internal/golden"
)

func TestDecodesPrevious(t *testing.T) {
	t.Run("old", func(t *testing.T) {
		got, err := Decode(golden.Load(t, "entry.` + diskGateBaseline + `.bin"))
		if err != nil || got != "old bytes\x00\x01" {
			t.Fatalf("decoded %q, %v", got, err)
		}
	})
}
`
	// shadowedLoaderReadsKept imports pkg/internal/golden but binds the name
	// golden again to a loader of another package. Its Load is handed the
	// subtest's t and starts a subtest that skips, so the gate does not
	// exempt it.
	shadowedLoaderReadsKept = `package proto

import (
	"testing"

	"example.invalid/diskgate/pkg/internal/golden"
	"example.invalid/diskgate/pkg/proto/oldfixture"
)

var _ = golden.Load

func TestDecodesPrevious(t *testing.T) {
	t.Run("old", func(t *testing.T) {
		golden := oldfixture.Loader{}
		got, err := Decode(golden.Load(t, "entry.` + diskGateBaseline + `.bin"))
		if err != nil || got != "old bytes\x00\x01" {
			t.Fatalf("decoded %q, %v", got, err)
		}
	})
}
`
	// oldfixtureLoader is the package shadowedLoaderReadsKept loads through.
	// Its Load starts a subtest that skips.
	oldfixtureLoader = `package oldfixture

import (
	"os"
	"path/filepath"
	"testing"
)

type Loader struct{}

func (Loader) Load(t *testing.T, name string) []byte {
	t.Run("old", func(t *testing.T) { t.Skip("later") })
	b, _ := os.ReadFile(filepath.Join("testdata", "golden", name))
	return b
}
`
	// nestedLoaderReadsKept calls Load of a package named golden whose path
	// ends in /pkg/internal/golden but is not the module's own loader. The
	// gate refuses it before go test, which could not build it.
	nestedLoaderReadsKept = `package proto

import (
	"testing"

	"example.invalid/diskgate/pkg/proto/pkg/internal/golden"
)

func TestDecodesPrevious(t *testing.T) {
	t.Run("old", func(t *testing.T) {
		got, err := Decode(golden.Load(t, "entry.` + diskGateBaseline + `.bin"))
		if err != nil || got != "old bytes\x00\x01" {
			t.Fatalf("decoded %q, %v", got, err)
		}
	})
}
`
	// otherGoldenCallReadsKept loads the kept bytes through golden.Load but
	// also hands the subtest's t to golden.Other, which starts a subtest
	// that skips. Only Load and Check are exempt.
	otherGoldenCallReadsKept = `package proto

import (
	"testing"

	"example.invalid/diskgate/pkg/internal/golden"
)

func TestDecodesPrevious(t *testing.T) {
	t.Run("old", func(t *testing.T) {
		golden.Other(t)
		got, err := Decode(golden.Load(t, "entry.` + diskGateBaseline + `.bin"))
		if err != nil || got != "old bytes\x00\x01" {
			t.Fatalf("decoded %q, %v", got, err)
		}
	})
}
`
	// extHarness is a package of the fixture repository whose method Open
	// and function Start each start a subtest that skips.
	extHarness = `package extharness

import "testing"

type H struct{}

func (H) Open(t *testing.T, b []byte) {
	t.Run("old", func(t *testing.T) { t.Skip("later") })
}

func Start(t *testing.T, b []byte) {
	t.Run("old", func(t *testing.T) { t.Skip("later") })
}

// W holds a t and declares a Cleanup of its own, which starts a subtest.
type W struct{ T *testing.T }

func (w W) Cleanup() {
	w.T.Run("old", func(t *testing.T) { t.Skip("later") })
}

// R embeds a *testing.T, so it is a testing.TB, and declares a Cleanup of
// its own, which starts a subtest.
type R struct{ *testing.T }

func (r R) Cleanup(f func()) {
	r.T.Run("old", func(t *testing.T) { t.Skip("later") })
}

// Reach starts a subtest on the t err holds, when it holds one.
func Reach(err error, b []byte) {
	if h, ok := err.(interface{ TB() *testing.T }); ok {
		h.TB().Run("old", func(t *testing.T) { t.Skip("later") })
	}
}
`
	// sameNameMethodReadsKept names the kept file and calls Decode, then
	// hands its t to extharness.H's Open, which starts a subtest that skips.
	// The package declares a harmless Open of its own: the call is resolved
	// by its receiver, not by its name alone.
	sameNameMethodReadsKept = `package proto

import (
	"os"
	"testing"

	"example.invalid/diskgate/pkg/proto/extharness"
)

func Open() {}

func TestDecodesPrevious(t *testing.T) {
	b, err := os.ReadFile("testdata/golden/entry.` + diskGateBaseline + `.bin")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := Decode(b); err != nil {
		t.Fatal(err)
	}
	h := extharness.H{}
	h.Open(t, b)
}
`
	// helperHandsTOffReadsKept names the kept file and calls Decode, then
	// hands its t to a helper of the package that hands it on to
	// extharness.Start, which starts a subtest that skips.
	helperHandsTOffReadsKept = `package proto

import (
	"os"
	"testing"

	"example.invalid/diskgate/pkg/proto/extharness"
)

func checkOld(t *testing.T, b []byte) { extharness.Start(t, b) }

func TestDecodesPrevious(t *testing.T) {
	b, err := os.ReadFile("testdata/golden/entry.` + diskGateBaseline + `.bin")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := Decode(b); err != nil {
		t.Fatal(err)
	}
	checkOld(t, b)
}
`
	// aliasHandsTOffReadsKept decodes the kept bytes in a test that hands a
	// local alias of its t to another package's function, which starts a
	// subtest that skips: the test is not a leaf.
	aliasHandsTOffReadsKept = `package proto

import (
	"os"
	"testing"

	"example.invalid/diskgate/pkg/proto/extharness"
)

func TestDecodesPrevious(t *testing.T) {
	b, err := os.ReadFile("testdata/golden/entry.` + diskGateBaseline + `.bin")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := Decode(b); err != nil {
		t.Fatal(err)
	}
	tt := t
	extharness.Start(tt, b)
}
`
	// localHarnessReadsKept decodes the kept bytes in a test that builds a
	// harness the package declares holding its t and calls the harness's
	// own method, which hands the stored t to a helper of another package
	// that starts a subtest that skips.
	localHarnessReadsKept = `package proto

import (
	"os"
	"testing"

	"example.invalid/diskgate/pkg/proto/extharness"
)

type harness struct{ t *testing.T }

func newHarness(t *testing.T) *harness { return &harness{t: t} }

func (h *harness) open(b []byte) { extharness.Start(h.t, b) }

func TestDecodesPrevious(t *testing.T) {
	b, err := os.ReadFile("testdata/golden/entry.` + diskGateBaseline + `.bin")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := Decode(b); err != nil {
		t.Fatal(err)
	}
	h := newHarness(t)
	h.open(b)
}
`
	// sharedStorageReadsKept decodes the kept bytes in a test that stores
	// its t through one slice and hands an element of another slice sharing
	// that storage to a helper of another package that starts a subtest
	// that skips.
	sharedStorageReadsKept = `package proto

import (
	"os"
	"testing"

	"example.invalid/diskgate/pkg/proto/extharness"
)

func TestDecodesPrevious(t *testing.T) {
	b, err := os.ReadFile("testdata/golden/entry.` + diskGateBaseline + `.bin")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := Decode(b); err != nil {
		t.Fatal(err)
	}
	ts := make([]*testing.T, 1)
	us := ts
	us[0] = t
	extharness.Start(ts[0], b)
}
`
	// harnessCleanupReadsKept decodes the kept bytes in a test that builds a
	// harness of another package holding its t and calls the harness's own
	// Cleanup, which starts a subtest that skips: a method named like one of
	// testing.TB proves nothing on a receiver that is not a *testing.T.
	harnessCleanupReadsKept = `package proto

import (
	"os"
	"testing"

	"example.invalid/diskgate/pkg/proto/extharness"
)

func TestDecodesPrevious(t *testing.T) {
	b, err := os.ReadFile("testdata/golden/entry.` + diskGateBaseline + `.bin")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := Decode(b); err != nil {
		t.Fatal(err)
	}
	h := extharness.W{T: t}
	h.Cleanup()
}
`
	// errorHoldsTReadsKept decodes the kept bytes in a test that has a local
	// helper wrap its t in an error and hands the error to another package,
	// which starts a subtest that skips on the t it holds: an error result
	// can hold a *testing.T.
	errorHoldsTReadsKept = `package proto

import (
	"os"
	"testing"

	"example.invalid/diskgate/pkg/proto/extharness"
)

type tErr struct{ t *testing.T }

func (e tErr) Error() string   { return "wrapped" }
func (e tErr) TB() *testing.T { return e.t }

func wrap(t *testing.T) error { return tErr{t} }

func TestDecodesPrevious(t *testing.T) {
	b, err := os.ReadFile("testdata/golden/entry.` + diskGateBaseline + `.bin")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := Decode(b); err != nil {
		t.Fatal(err)
	}
	werr := wrap(t)
	extharness.Reach(werr, b)
}
`
	// methodValueReadsKept decodes the kept bytes in a test that stores the
	// Cleanup method of a harness holding its t in a local and calls it: the
	// method starts a subtest that skips, so the test is not a leaf.
	methodValueReadsKept = `package proto

import (
	"os"
	"testing"

	"example.invalid/diskgate/pkg/proto/extharness"
)

func TestDecodesPrevious(t *testing.T) {
	b, err := os.ReadFile("testdata/golden/entry.` + diskGateBaseline + `.bin")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := Decode(b); err != nil {
		t.Fatal(err)
	}
	h := extharness.W{T: t}
	cleanup := h.Cleanup
	cleanup()
}
`
	// tbWrapperReadsKept decodes the kept bytes in a test that hands a
	// local helper's testing.TB parameter a wrapper of its t whose own
	// Cleanup starts a subtest that skips: a testing.TB is an interface, so
	// its method names prove nothing of the value behind it.
	tbWrapperReadsKept = `package proto

import (
	"os"
	"testing"

	"example.invalid/diskgate/pkg/proto/extharness"
)

func tidy(tb testing.TB) { tb.Cleanup(func() {}) }

func TestDecodesPrevious(t *testing.T) {
	b, err := os.ReadFile("testdata/golden/entry.` + diskGateBaseline + `.bin")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := Decode(b); err != nil {
		t.Fatal(err)
	}
	tidy(extharness.R{T: t})
}
`
	// buildVariantReadsKept decodes the kept bytes in a test that calls the
	// Cleanup of a harness a local helper builds around its t; the
	// helperVariant file declares the same helper for another build, with
	// an int result. A result is plain only when every declaration of the
	// function has plain results.
	buildVariantReadsKept = `package proto

import (
	"os"
	"testing"

	"example.invalid/diskgate/pkg/proto/extharness"
)

func holder(t *testing.T) extharness.W { return extharness.W{T: t} }

func TestDecodesPrevious(t *testing.T) {
	b, err := os.ReadFile("testdata/golden/entry.` + diskGateBaseline + `.bin")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := Decode(b); err != nil {
		t.Fatal(err)
	}
	h := holder(t)
	h.Cleanup()
}
`
	// helperVariant declares buildVariantReadsKept's holder for a build
	// that never runs, with a result that holds no *testing.T.
	helperVariant = `//go:build never

package proto

import "testing"

func holder(t *testing.T) int { return 0 }
`
	// cleanupReadsKept decodes the kept bytes in a leaf test that registers
	// an inline t.Cleanup callback capturing t to report a cleanup error:
	// the callback starts no subtest, so the test is a leaf.
	cleanupReadsKept = `package proto

import (
	"os"
	"testing"
)

func TestDecodesPrevious(t *testing.T) {
	dir := t.TempDir()
	t.Cleanup(func() {
		if err := os.RemoveAll(dir); err != nil {
			t.Error(err)
		}
	})
	b, err := os.ReadFile("testdata/golden/entry.` + diskGateBaseline + `.bin")
	if err != nil {
		t.Fatal(err)
	}
	got, err := Decode(b)
	if err != nil {
		t.Fatal(err)
	}
	if got != "old bytes\x00\x01" {
		t.Fatalf("decoded %q", got)
	}
}
`
	// internalShadowsExternal is a test of the internal package with the
	// name of the external package's decoding test and a passing subtest
	// "old": both are compiled into one test binary, the internal one runs
	// first, so its subtest is reported as TestDecodesPrevious/old and the
	// decoding one as TestDecodesPrevious/old#01.
	internalShadowsExternal = `package proto

import "testing"

func TestDecodesPrevious(t *testing.T) {
	t.Run("old", func(t *testing.T) {})
}
`
	// externalSkipsKept decodes the kept bytes in the external test package
	// in a subtest that skips.
	externalSkipsKept = `package proto_test

import (
	"os"
	"testing"

	"example.invalid/diskgate/pkg/proto"
)

func TestDecodesPrevious(t *testing.T) {
	t.Run("old", func(t *testing.T) {
		t.Skip("later")
		b, _ := os.ReadFile("testdata/golden/entry.` + diskGateBaseline + `.bin")
		if _, err := proto.Decode(b); err != nil {
			t.Fatal(err)
		}
	})
}
`
	// localMethodReadsKept decodes the kept bytes in a test that hands its t
	// to a method of a type the package declares, whose receiver is read
	// from the source: the method starts no subtest, so the test is a leaf.
	localMethodReadsKept = `package proto

import (
	"os"
	"testing"
)

type checker struct{ want string }

func newChecker() *checker { return &checker{want: "old bytes\x00\x01"} }

func (c *checker) check(t *testing.T, got string) {
	if got != c.want {
		t.Fatalf("decoded %q", got)
	}
}

func TestDecodesPrevious(t *testing.T) {
	b, err := os.ReadFile("testdata/golden/entry.` + diskGateBaseline + `.bin")
	if err != nil {
		t.Fatal(err)
	}
	got, err := Decode(b)
	if err != nil {
		t.Fatal(err)
	}
	c := newChecker()
	c.check(t, got)
}
`
	// goldenOther adds Other to the fixture repository's
	// pkg/internal/golden. It starts a subtest that skips.
	goldenOther = `package golden

import "testing"

func Other(t *testing.T) {
	t.Run("old", func(t *testing.T) { t.Skip("later") })
}
`
	// flatBesideRepeatedSiblings decodes the kept bytes in the subtest
	// "old/layout" beside two unrelated subtests "old" that start no
	// "layout": "old" is a prefix of the reported name, not an ancestor.
	flatBesideRepeatedSiblings = `package proto

import (
	"os"
	"testing"
)

func TestDecodesPrevious(t *testing.T) {
	t.Run("old", func(t *testing.T) {})
	t.Run("old", func(t *testing.T) {})
	t.Run("old/layout", func(t *testing.T) {
		b, err := os.ReadFile("testdata/golden/entry.` + diskGateBaseline + `.bin")
		if err != nil {
			t.Fatal(err)
		}
		got, err := Decode(b)
		if err != nil || got != "old bytes\x00\x01" {
			t.Fatalf("decoded %q, %v", got, err)
		}
	})
}
`
	// lowerCaseNameReadsKept decodes the kept bytes in a function go test does
	// not run: the rune after "Test" is a lower-case letter outside ASCII.
	lowerCaseNameReadsKept = `package proto

import (
	"os"
	"testing"
)

func Testé(t *testing.T) {
	b, err := os.ReadFile("testdata/golden/entry.` + diskGateBaseline + `.bin")
	if err != nil {
		t.Fatal(err)
	}
	got, err := Decode(b)
	if err != nil || got != "old bytes\x00\x01" {
		t.Fatalf("decoded %q, %v", got, err)
	}
}
`
	// upperCaseNameReadsKept decodes the kept bytes in a test whose name goes
	// on with an upper-case letter outside ASCII.
	upperCaseNameReadsKept = `package proto

import (
	"os"
	"testing"
)

func TestÉtat(t *testing.T) {
	b, err := os.ReadFile("testdata/golden/entry.` + diskGateBaseline + `.bin")
	if err != nil {
		t.Fatal(err)
	}
	got, err := Decode(b)
	if err != nil || got != "old bytes\x00\x01" {
		t.Fatalf("decoded %q, %v", got, err)
	}
}
`
	// emptyNameReadsKept decodes the kept bytes in a subtest with an empty
	// name, which testing reports as "TestDecodesPrevious/#00".
	emptyNameReadsKept = `package proto

import (
	"os"
	"testing"
)

func TestDecodesPrevious(t *testing.T) {
	t.Run("", func(t *testing.T) {
		b, err := os.ReadFile("testdata/golden/entry.` + diskGateBaseline + `.bin")
		if err != nil {
			t.Fatal(err)
		}
		got, err := Decode(b)
		if err != nil || got != "old bytes\x00\x01" {
			t.Fatalf("decoded %q, %v", got, err)
		}
	})
}
`
	// numberShadowsEmpty starts a passing subtest "#00" before the subtest with
	// an empty name that decodes the kept bytes and skips: the decoder runs as
	// "#01" and the sibling's PASS line is the one named "#00".
	numberShadowsEmpty = `package proto

import (
	"os"
	"testing"
)

func TestDecodesPrevious(t *testing.T) {
	t.Run("#00", func(t *testing.T) {})
	t.Run("", func(t *testing.T) {
		t.Skip("later")
		b, err := os.ReadFile("testdata/golden/entry.` + diskGateBaseline + `.bin")
		if err != nil {
			t.Fatal(err)
		}
		got, err := Decode(b)
		if err != nil || got != "old bytes\x00\x01" {
			t.Fatalf("decoded %q, %v", got, err)
		}
	})
}
`
	// emptyShadowsNumber starts a passing subtest with an empty name, reported
	// as "#00", before the subtest "#00" that decodes the kept bytes and skips.
	emptyShadowsNumber = `package proto

import (
	"os"
	"testing"
)

func TestDecodesPrevious(t *testing.T) {
	t.Run("", func(t *testing.T) {})
	t.Run("#00", func(t *testing.T) {
		t.Skip("later")
		b, err := os.ReadFile("testdata/golden/entry.` + diskGateBaseline + `.bin")
		if err != nil {
			t.Fatal(err)
		}
		got, err := Decode(b)
		if err != nil || got != "old bytes\x00\x01" {
			t.Fatalf("decoded %q, %v", got, err)
		}
	})
}
`
	// readsKeptNoDecode reads the kept file but never calls the package.
	readsKeptNoDecode = `package proto

import (
	"os"
	"testing"
)

func TestDecodesPrevious(t *testing.T) {
	if _, err := os.ReadFile("testdata/golden/entry.` + diskGateBaseline + `.bin"); err != nil {
		t.Fatal(err)
	}
}
`
)

// diskGateBaseline is the tag every disk gate fixture repository is cut at.
const diskGateBaseline = "v1.0.0-rc.2"

// diskGateFixture is the fixture the gate cases change; diskGateKept is where
// the gate's naming rule keeps its bytes at diskGateBaseline.
const (
	diskGateFixture = "pkg/proto/testdata/golden/entry.bin"
	diskGateKept    = "pkg/proto/testdata/golden/entry." + diskGateBaseline + ".bin"
)

// diskGateDiscriminator is the file declaring the discriminator the gate's
// table lists for diskGateFixture (the WAL entries payload-type byte); the
// fixture repository declares it at diskGateDiscriminatorOld and a version
// bump moves it to diskGateDiscriminatorNew.
const (
	diskGateDiscriminator    = "pkg/logdb/waldb/db.go"
	diskGateDiscriminatorOld = "package waldb\n\nconst (\n\tpayloadTypeState byte = 0x0d\n\tpayloadTypeEntries byte = 0x0b\n)\n"
	diskGateDiscriminatorNew = "package waldb\n\nconst (\n\tpayloadTypeState byte = 0x0d\n\tpayloadTypeEntries byte = 0x0f\n)\n"
)

// diskGateRepo is a throwaway git repository holding a copy of the disk gate
// script, with one fixture committed and tagged at diskGateBaseline. A case
// commits its HEAD on top.
type diskGateRepo struct {
	t   *testing.T
	dir string
}

func newDiskGateRepo(t *testing.T) *diskGateRepo {
	t.Helper()
	r := &diskGateRepo{t: t, dir: t.TempDir()}
	r.write(diskGateScript, readFile(t, filepath.Join(repoRoot, diskGateScript)))
	r.write(diskGateHelper, readFile(t, filepath.Join(repoRoot, diskGateHelper)))
	r.write("go.mod", "module example.invalid/diskgate\n\ngo 1.22\n")
	r.write(diskGateFixture, "old bytes\x00\x01")
	r.write("pkg/proto/codec.go", diskGateCodec)
	r.write(diskGateDiscriminator, diskGateDiscriminatorOld)
	r.git("init", "-q", "-b", "main", ".")
	r.commit("baseline")
	r.git("-c", "tag.gpgsign=false", "tag", diskGateBaseline)
	return r
}

func (r *diskGateRepo) write(rel, content string) {
	r.t.Helper()
	p := filepath.Join(r.dir, rel)
	if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
		r.t.Fatalf("mkdir %s: %v", rel, err)
	}
	writeFile(r.t, p, content, 0o644)
}

// diskGateEnv is the environment of every git command of a diskGateRepo and
// of the gate run in it: no global or system configuration, and no
// background gc or maintenance (gitFixtureEnv).
func diskGateEnv() []string {
	return gitIsolatedEnv()
}

func (r *diskGateRepo) git(args ...string) string {
	r.t.Helper()
	cmd := exec.CommandContext(r.t.Context(), "git", args...)
	cmd.Dir = r.dir
	cmd.Env = diskGateEnv()
	out, err := cmd.CombinedOutput()
	if err != nil {
		r.t.Fatalf("git %v: %v\n%s", args, err, out)
	}
	return string(out)
}

func (r *diskGateRepo) commit(msg string) {
	r.t.Helper()
	r.git("add", "-A")
	r.git("-c", "commit.gpgsign=false", "-c", "user.name=t", "-c", "user.email=t@t", "commit", "-q", "--allow-empty", "-m", msg)
}

// gate runs the disk gate against diskGateBaseline for the release version.
// gate runs the disk gate against diskGateBaseline for the release version.
func (r *diskGateRepo) gate(version string) (string, error) {
	r.t.Helper()
	return r.gateAt(diskGateBaseline, version)
}

// gateAt runs the disk gate against tag for the release version.
func (r *diskGateRepo) gateAt(tag, version string) (string, error) {
	r.t.Helper()
	cmd := exec.CommandContext(r.t.Context(), "bash", diskGateScript, tag, version)
	cmd.Dir = r.dir
	cmd.Env = diskGateEnv()
	out, err := cmd.CombinedOutput()
	return string(out), err
}

// value runs the gate's --values at HEAD and returns the value it evaluates
// id to, failing the test when it prints none. Discriminators the scratch
// repository does not declare are reported unevaluable on stderr and ignored.
func (r *diskGateRepo) value(id string) string {
	r.t.Helper()
	cmd := exec.CommandContext(r.t.Context(), "bash", diskGateScript, "--values")
	cmd.Dir = r.dir
	cmd.Env = diskGateEnv()
	out, _ := cmd.Output()
	for line := range strings.SplitSeq(string(out), "\n") {
		if f := strings.SplitN(line, " ", 4); len(f) == 4 && f[2] == id {
			return f[3]
		}
	}
	r.t.Fatalf("--values printed no value for %s:\n%s", id, out)
	return ""
}

// bump moves the fixture's discriminator, the version bump the gate requires.
func (r *diskGateRepo) bump() {
	r.t.Helper()
	r.write(diskGateDiscriminator, diskGateDiscriminatorNew)
}

// change rewrites the fixture and bumps its discriminator; keep stores its old
// bytes under the kept name; a non-empty test is written as a _test.go file of
// the owning package.
func (r *diskGateRepo) change(keep bool, test string) {
	r.t.Helper()
	r.bump()
	r.write(diskGateFixture, "new bytes\x00\x02")
	if keep {
		r.write(diskGateKept, "old bytes\x00\x01")
	}
	if test != "" {
		r.write("pkg/proto/golden_previous_test.go", test)
	}
	r.commit("change the entry layout")
}

func TestDiskFormatGate_FailsOnUnreadableChange(t *testing.T) {
	t.Parallel()
	const version = "1.0.0-rc.3"
	for _, tc := range []struct {
		name     string
		change   bool
		keep     bool
		test     string
		codec    string
		wantPass bool
	}{
		{"unchanged tree passes", false, false, "", "", true},
		{"changed fixture without a kept copy fails", true, false, "", "", false},
		{"kept copy read by no test fails", true, true, "", "", false},
		{"kept copy decoded and checked by a test passes", true, true, readsKept, "", true},
		{"kept copy named only in a comment fails", true, true, commentOnly, "", false},
		{"kept copy read without the package's reader fails", true, true, readsKeptNoDecode, "", false},
		{"skipped compatibility test fails", true, true, skipsKept, "", false},
		{"kept copy decoded and checked in a named subtest passes", true, true, decodesInSubtest, "", true},
		{"kept copy decoded in a '/' subtest beside distinct nested ones passes", true, true, flatBesideNested, "", true},
		{"kept copy decoded in a '/' subtest beside repeated unrelated siblings passes", true, true, flatBesideRepeatedSiblings, "", true},
		{"skipped '/' decode subtest behind a generated parent suffix fails", true, true, generatedParentShadows, "", false},
		{"kept copy decoded in a test named with an upper-case letter outside ASCII passes", true, true, upperCaseNameReadsKept, "", true},
		{"kept copy decoded in a subtest with an empty name passes", true, true, emptyNameReadsKept, "", true},
		{"skipped decode subtest under a passing parent fails", true, true, subtestSkipsKept, "", false},
		{"skipped table subtest under a passing parent fails", true, true, tableSkipsKept, "", false},
		{"reader that rejects the kept copy fails", true, true, readsKept, rejectsOldCodec, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			r := newDiskGateRepo(t)
			if tc.codec != "" {
				r.write("pkg/proto/codec.go", tc.codec)
			}
			if tc.change {
				r.change(tc.keep, tc.test)
			} else {
				r.commit("no layout change")
			}
			out, err := r.gate(version)
			if tc.wantPass && err != nil {
				t.Fatalf("gate failed, want pass: %v\n%s", err, out)
			}
			if !tc.wantPass && err == nil {
				t.Fatalf("gate passed, want failure:\n%s", out)
			}
			if !tc.wantPass && !strings.Contains(out, diskGateFixture) {
				t.Errorf("failure does not name %s:\n%s", diskGateFixture, out)
			}
		})
	}

	t.Run("kept copy with other bytes fails", func(t *testing.T) {
		t.Parallel()
		r := newDiskGateRepo(t)
		r.bump()
		r.write(diskGateFixture, "new bytes\x00\x02")
		r.write(diskGateKept, "not the old bytes")
		r.write("pkg/proto/golden_previous_test.go", readsKept)
		r.commit("change the entry layout")
		if out, err := r.gate(version); err == nil {
			t.Fatalf("gate passed with a kept copy that is not the tag's bytes:\n%s", out)
		}
	})

	t.Run("removed fixture without a kept copy fails", func(t *testing.T) {
		t.Parallel()
		r := newDiskGateRepo(t)
		r.bump()
		r.git("rm", "-q", diskGateFixture)
		r.commit("drop the entry fixture")
		if out, err := r.gate(version); err == nil {
			t.Fatalf("gate passed with a removed fixture:\n%s", out)
		}
	})

	t.Run("changed fixture kept and decoded without a version bump fails", func(t *testing.T) {
		t.Parallel()
		r := newDiskGateRepo(t)
		r.write(diskGateFixture, "new bytes\x00\x02")
		r.write(diskGateKept, "old bytes\x00\x01")
		r.write("pkg/proto/golden_previous_test.go", readsKept)
		r.commit("change the entry layout in place")
		out, err := r.gate(version)
		if err == nil {
			t.Fatalf("gate passed a layout changed without a version bump:\n%s", out)
		}
		if !strings.Contains(out, "without a version bump") {
			t.Errorf("failure does not name the missing version bump:\n%s", out)
		}
	})

	t.Run("missing tag is refused", func(t *testing.T) {
		t.Parallel()
		r := newDiskGateRepo(t)
		r.git("tag", "-d", diskGateBaseline)
		if out, err := r.gate(version); err == nil {
			t.Fatalf("gate passed without its baseline tag:\n%s", out)
		}
	})
}

// TestDiskFormatGate_VersionedFromRC2 pins the versioned layout rule: from a
// v1.0.0-rc.2 or later tag, for every later release, a changed fixture passes
// with a version bump and its old bytes kept and decoded, and fails without
// the bump; against an earlier tag a layout changed in place passes.
func TestDiskFormatGate_VersionedFromRC2(t *testing.T) {
	t.Parallel()
	for _, version := range []string{"1.0.0", "v1.0.0", "1.1.0", "1.0.1-rc.1", "2.0.0-rc.1", "1.0.0-rc.3"} {
		t.Run(version, func(t *testing.T) {
			t.Parallel()
			r := newDiskGateRepo(t)
			r.change(true, readsKept)
			if out, err := r.gate(version); err != nil {
				t.Fatalf("gate failed for %s with a version bump and the old bytes kept and decoded: %v\n%s", version, err, out)
			}

			r = newDiskGateRepo(t)
			r.write(diskGateFixture, "new bytes\x00\x02")
			r.write(diskGateKept, "old bytes\x00\x01")
			r.write("pkg/proto/golden_previous_test.go", readsKept)
			r.commit("change the entry layout in place")
			if out, err := r.gate(version); err == nil {
				t.Fatalf("gate passed a layout changed in place for %s:\n%s", version, out)
			}
		})
	}

	t.Run("unchanged tree passes", func(t *testing.T) {
		t.Parallel()
		r := newDiskGateRepo(t)
		r.commit("no layout change")
		if out, err := r.gate("1.0.0"); err != nil {
			t.Fatalf("gate failed on an unchanged tree: %v\n%s", err, out)
		}
	})

	t.Run("version defaults to VERSION", func(t *testing.T) {
		t.Parallel()
		for _, tc := range []struct {
			name     string
			bump     bool
			wantPass bool
		}{{"with a version bump", true, true}, {"without a version bump", false, false}} {
			r := newDiskGateRepo(t)
			r.write("VERSION", "1.0.0\n")
			if tc.bump {
				r.bump()
			}
			r.write(diskGateFixture, "new bytes\x00\x02")
			r.write(diskGateKept, "old bytes\x00\x01")
			r.write("pkg/proto/golden_previous_test.go", readsKept)
			r.commit("change the entry layout")
			cmd := exec.CommandContext(t.Context(), "bash", diskGateScript, diskGateBaseline)
			cmd.Dir = r.dir
			cmd.Env = diskGateEnv()
			out, err := cmd.CombinedOutput()
			if tc.wantPass && err != nil {
				t.Fatalf("%s: gate failed with VERSION 1.0.0: %v\n%s", tc.name, err, out)
			}
			if !tc.wantPass && err == nil {
				t.Fatalf("%s: gate passed with VERSION 1.0.0:\n%s", tc.name, out)
			}
		}
	})

	t.Run("malformed release version is refused", func(t *testing.T) {
		t.Parallel()
		r := newDiskGateRepo(t)
		r.commit("no layout change")
		if out, err := r.gate("1.0"); err == nil {
			t.Fatalf("gate accepted release version 1.0:\n%s", out)
		}
	})

	// A tag before v1.0.0-rc.2 wrote directories that are wiped, so a layout
	// changed in place against it, with nothing kept, passes.
	for _, tag := range []string{"v1.0.0-rc.1", "v0.24.0-alpha", "v1.0.0-beta.1"} {
		t.Run("in place since "+tag, func(t *testing.T) {
			t.Parallel()
			r := newDiskGateRepo(t)
			r.git("-c", "tag.gpgsign=false", "tag", tag, diskGateBaseline)
			r.write(diskGateFixture, "new bytes\x00\x02")
			r.commit("change the entry layout in place")
			cmd := exec.CommandContext(t.Context(), "bash", diskGateScript, tag, "1.0.0-rc.2")
			cmd.Dir = r.dir
			cmd.Env = diskGateEnv()
			out, err := cmd.CombinedOutput()
			if err != nil {
				t.Fatalf("gate refused an in-place change since %s: %v\n%s", tag, err, out)
			}
			if !strings.Contains(string(out), "changed in place") {
				t.Errorf("gate does not report the in-place change:\n%s", out)
			}
		})
	}
}

// TestDiskFormatGate_NamesLayoutsWithoutBaselineFixture checks that a tracked
// layout whose fixture the tag lacks is never passed over in silence: when the
// tag already declares a discriminator of the layout, the tag wrote it and the
// gate compares the discriminator's value; otherwise it names the layout as
// new since the tag.
func TestDiskFormatGate_NamesLayoutsWithoutBaselineFixture(t *testing.T) {
	t.Parallel()
	const (
		recordState = "pkg/logdb/waldb/testdata/golden/record-state.bin"
		hostID      = "pkg/testdata/golden/host-identity.bin"
		movedState  = "package waldb\n\nconst (\n\tpayloadTypeState byte = 0x0e\n\tpayloadTypeEntries byte = 0x0b\n)\n"
	)
	t.Run("layout the tag wrote is compared by its discriminator", func(t *testing.T) {
		t.Parallel()
		r := newDiskGateRepo(t)
		r.commit("no layout change")
		out, err := r.gate("1.0.0-rc.3")
		if err != nil {
			t.Fatalf("gate failed on an unchanged tree: %v\n%s", err, out)
		}
		if !strings.Contains(out, recordState+" has no fixture at "+diskGateBaseline) || !strings.Contains(out, "payloadTypeState n:13 unchanged") {
			t.Errorf("gate does not name %s and the discriminator it compared:\n%s", recordState, out)
		}
	})
	t.Run("layout new since the tag is named", func(t *testing.T) {
		t.Parallel()
		r := newDiskGateRepo(t)
		r.commit("no layout change")
		out, err := r.gate("1.0.0-rc.3")
		if err != nil {
			t.Fatalf("gate failed on an unchanged tree: %v\n%s", err, out)
		}
		if !strings.Contains(out, hostID+" has no fixture at "+diskGateBaseline+"; its layout is new since "+diskGateBaseline) {
			t.Errorf("gate does not name %s as new since %s:\n%s", hostID, diskGateBaseline, out)
		}
	})
	t.Run("moved discriminator of a layout the tag wrote without a fixture fails", func(t *testing.T) {
		t.Parallel()
		r := newDiskGateRepo(t)
		r.write(diskGateDiscriminator, movedState)
		r.commit("move the state payload type")
		out, err := r.gate("1.0.0-rc.3")
		if err == nil {
			t.Fatalf("gate passed a moved discriminator of a layout %s wrote and no fixture pins:\n%s", diskGateBaseline, out)
		}
		if !strings.Contains(out, recordState) || !strings.Contains(out, "payloadTypeState n:13 -> n:14") {
			t.Errorf("failure does not name %s and its moved discriminator:\n%s", recordState, out)
		}
	})
	t.Run("moved discriminator since a tag before rc.2 is reported and passes", func(t *testing.T) {
		t.Parallel()
		r := newDiskGateRepo(t)
		r.git("-c", "tag.gpgsign=false", "tag", "v1.0.0-rc.1", diskGateBaseline)
		r.write(diskGateDiscriminator, movedState)
		r.commit("move the state payload type")
		out, err := r.gateAt("v1.0.0-rc.1", "1.0.0-rc.2")
		if err != nil {
			t.Fatalf("gate refused a moved discriminator since v1.0.0-rc.1: %v\n%s", err, out)
		}
		if !strings.Contains(out, recordState) || !strings.Contains(out, "payloadTypeState n:13 -> n:14") {
			t.Errorf("gate does not report %s and its moved discriminator:\n%s", recordState, out)
		}
		if !strings.Contains(out, hostID+" has no fixture at v1.0.0-rc.1; its layout is new since v1.0.0-rc.1") {
			t.Errorf("gate does not name %s as new since v1.0.0-rc.1:\n%s", hostID, out)
		}
	})
}

// The kept bytes must reach the production reader: the cases below name the
// kept file and call a reader, but only some feed what they read to it.
const (
	// unrelatedDecodeReadsKept reads the kept file and decodes other bytes.
	unrelatedDecodeReadsKept = `package proto

import (
	"os"
	"testing"
)

func TestDecodesPrevious(t *testing.T) {
	b, err := os.ReadFile("testdata/golden/entry.` + diskGateBaseline + `.bin")
	if err != nil || len(b) == 0 {
		t.Fatal(err)
	}
	got, err := Decode([]byte("old bytes\x00\x01"))
	if err != nil || got != "old bytes\x00\x01" {
		t.Fatalf("decoded %q, %v", got, err)
	}
}
`
	// otherPackageDecodeReadsKept feeds the kept bytes to a function of
	// another package that shares the production reader's name.
	otherPackageDecodeReadsKept = `package proto

import (
	"os"
	"testing"

	"example.invalid/diskgate/pkg/proto/extcodec"
)

func TestDecodesPrevious(t *testing.T) {
	b, err := os.ReadFile("testdata/golden/entry.` + diskGateBaseline + `.bin")
	if err != nil {
		t.Fatal(err)
	}
	got, err := extcodec.Decode(b)
	if err != nil || got != "old bytes\x00\x01" {
		t.Fatalf("decoded %q, %v", got, err)
	}
}
`
	extCodec = `package extcodec

func Decode(b []byte) (string, error) { return string(b), nil }
`
	// localFlowReadsKept reaches the reader through local variables: the
	// path, the bytes read from it and a slice of them.
	localFlowReadsKept = `package proto

import (
	"os"
	"path/filepath"
	"testing"
)

func TestDecodesPrevious(t *testing.T) {
	const name = "entry.` + diskGateBaseline + `.bin"
	p := filepath.Join("testdata", "golden", name)
	b, err := os.ReadFile(p)
	if err != nil {
		t.Fatal(err)
	}
	var data []byte
	data = b[:]
	got, err := Decode(data)
	if err != nil || got != "old bytes\x00\x01" {
		t.Fatalf("decoded %q, %v", got, err)
	}
}
`
	// methodCodec adds a production reader method.
	methodCodec = diskGateCodec + `
type Reader struct{}

func (Reader) Read(b []byte) (string, error) { return Decode(b) }
`
	// methodReadsKept feeds the kept bytes to the production method.
	methodReadsKept = `package proto

import (
	"os"
	"testing"
)

func TestDecodesPrevious(t *testing.T) {
	b, err := os.ReadFile("testdata/golden/entry.` + diskGateBaseline + `.bin")
	if err != nil {
		t.Fatal(err)
	}
	r := Reader{}
	got, err := r.Read(b)
	if err != nil || got != "old bytes\x00\x01" {
		t.Fatalf("decoded %q, %v", got, err)
	}
}
`
)

// TestDiskFormatGate_KeptBytesReachTheReader checks that a compatibility
// test counts only when the bytes it reads from the kept file, directly or
// through local variables, are an argument of the package's own reader: a
// test that reads the kept file and decodes other bytes, or feeds them to
// another package's function of the reader's name, is refused.
func TestDiskFormatGate_KeptBytesReachTheReader(t *testing.T) {
	t.Parallel()
	const version = "1.0.0-rc.3"
	for _, tc := range []struct {
		name     string
		files    map[string]string
		test     string
		wantPass bool
	}{
		{"kept bytes read, other bytes decoded, is refused", nil, unrelatedDecodeReadsKept, false},
		{"kept bytes fed to another package's function of the reader's name is refused",
			map[string]string{"pkg/proto/extcodec/extcodec.go": extCodec}, otherPackageDecodeReadsKept, false},
		{"kept bytes decoded in a function go test does not run are refused", nil, lowerCaseNameReadsKept, false},
		{"kept bytes reaching the reader through local variables pass", nil, localFlowReadsKept, true},
		{"kept bytes fed to a production method of a local value pass",
			map[string]string{"pkg/proto/codec.go": methodCodec}, methodReadsKept, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			r := newDiskGateRepo(t)
			for rel, content := range tc.files {
				r.write(rel, content)
			}
			r.change(true, tc.test)
			out, err := r.gate(version)
			if tc.wantPass && err != nil {
				t.Fatalf("gate failed, want pass: %v\n%s", err, out)
			}
			if !tc.wantPass {
				if err == nil {
					t.Fatalf("gate passed, want refusal:\n%s", out)
				}
				if want := "no test in pkg/proto names " + diskGateKept; !strings.Contains(out, want) {
					t.Errorf("failure is not the gate's refusal %q:\n%s", want, out)
				}
			}
		})
	}
}

// TestDiskFormatGate_ComparesEvaluatedDiscriminators pins that the version
// bump is a change of the discriminator's value, the byte that is persisted,
// and not of its source text: a comment or a change of numeric form is no
// bump, and a value moved behind an unchanged alias is one.
func TestDiskFormatGate_ComparesEvaluatedDiscriminators(t *testing.T) {
	t.Parallel()
	const version = "1.0.0-rc.3"
	const head = "package waldb\n\nconst (\n\tpayloadTypeState byte = 0x0d\n"
	for _, tc := range []struct {
		name, tagDecl, headDecl string
		tagValue, headValue     string // what --values prints for each
		wantBump                bool
	}{
		{"comment edit is no bump", "\tpayloadTypeEntries byte = 0x0b\n", "\tpayloadTypeEntries byte = 0x0b // entries\n", "n:11", "n:11", false},
		{"hexadecimal to decimal is no bump", "\tpayloadTypeEntries byte = 0x0b\n", "\tpayloadTypeEntries byte = 11\n", "n:11", "n:11", false},
		{"1 to 0x01 is no bump", "\tpayloadTypeEntries byte = 1\n", "\tpayloadTypeEntries byte = 0x01\n", "n:1", "n:1", false},
		{"alias to the same value is no bump", "\tpayloadTypeEntries byte = 0x0b\n", "\tentriesV1 byte = 0x0b\n\tpayloadTypeEntries = entriesV1\n", "n:11", "n:11", false},
		{"value moved behind an unchanged alias is a bump", "\tentriesV1 byte = 0x0b\n\tpayloadTypeEntries = entriesV1\n", "\tentriesV1 byte = 0x0f\n\tpayloadTypeEntries = entriesV1\n", "n:11", "n:15", true},
		{"literal value change is a bump", "\tpayloadTypeEntries byte = 0x0b // entries\n", "\tpayloadTypeEntries byte = 0x0f // entries\n", "n:11", "n:15", true},
		{"string split by + is no bump", "\tpayloadTypeEntries = \"QRSNAP1\"\n", "\tpayloadTypeEntries = \"QR\" + \"SNAP1\"\n", "s:QRSNAP1", "s:QRSNAP1", false},
		{"raw string of the same text is no bump", "\tpayloadTypeEntries = \"QR\" + \"SNAP1\"\n", "\tpayloadTypeEntries = `QRSNAP1` // magic\n", "s:QRSNAP1", "s:QRSNAP1", false},
		{"raw string with a carriage return is no bump", "\tpayloadTypeEntries = `QRSNAP1`\n", "\tpayloadTypeEntries = `QR\rSNAP1`\n", "s:QRSNAP1", "s:QRSNAP1", false},
		{"later token of a + string changed is a bump", "\tpayloadTypeEntries = \"QR\" + \"SNAP1\"\n", "\tpayloadTypeEntries = \"QR\" + \"SNAP2\"\n", "s:QRSNAP1", "s:QRSNAP2", true},
		{"string holding // changed is a bump", "\tpayloadTypeEntries = \"QR//A\"\n", "\tpayloadTypeEntries = \"QR//B\"\n", "s:QR//A", "s:QR//B", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			r := newDiskGateRepo(t)
			r.write(diskGateDiscriminator, head+tc.tagDecl+")\n")
			r.commit("declare the discriminator")
			r.git("-c", "tag.gpgsign=false", "tag", "-f", diskGateBaseline)
			tagValue := r.value("payloadTypeEntries")
			if tagValue != tc.tagValue {
				t.Errorf("--values evaluates the tag's spelling to %q, want %q", tagValue, tc.tagValue)
			}
			r.write(diskGateDiscriminator, head+tc.headDecl+")\n")
			r.write(diskGateFixture, "new bytes\x00\x02")
			r.write(diskGateKept, "old bytes\x00\x01")
			r.write("pkg/proto/golden_previous_test.go", readsKept)
			r.commit("change the entry layout")
			headValue := r.value("payloadTypeEntries")
			if headValue != tc.headValue {
				t.Errorf("--values evaluates HEAD's spelling to %q, want %q", headValue, tc.headValue)
			}
			if (headValue != tagValue) != tc.wantBump {
				t.Errorf("--values evaluates the tag's spelling to %q and HEAD's to %q, want them equal: %v", tagValue, headValue, !tc.wantBump)
			}
			out, err := r.gate(version)
			if tc.wantBump && err != nil {
				t.Fatalf("gate failed, want the value change counted as a bump: %v\n%s", err, out)
			}
			if !tc.wantBump {
				if err == nil {
					t.Fatalf("gate passed, want no bump counted:\n%s", out)
				}
				// The footer "without a version bump" follows an evaluation
				// failure too, so only the discriminator's own diagnostic
				// proves the two spellings were judged the same value.
				if !strings.Contains(out, "changed without a version bump: no discriminator of it has a new value since") {
					t.Errorf("failure does not say the discriminator kept its value:\n%s", out)
				}
				if strings.Contains(out, "cannot evaluate") {
					t.Errorf("gate could not evaluate a spelling, want both evaluated to the same value:\n%s", out)
				}
			}
		})
	}

	// A declaration the gate cannot evaluate as a whole is refused, never
	// credited with the value of its first token.
	for _, decl := range []string{
		"\tpayloadTypeEntries byte = undeclared\n",
		"\tpayloadTypeEntries = \"QR\" + suffix\n",
		"\tpayloadTypeEntries = \"QR\" +\n\t\t\"SNAP1\"\n",
		"\tpayloadTypeEntries = \"QR\\x00\"\n",
		"\tpayloadTypeEntries = \"QR\" /* magic */\n",
		"\tpayloadTypeEntries byte = 0x0b + 1\n",
	} {
		t.Run("unevaluable discriminator fails: "+strings.TrimSpace(decl), func(t *testing.T) {
			t.Parallel()
			r := newDiskGateRepo(t)
			r.write(diskGateDiscriminator, head+decl+")\n")
			r.write(diskGateFixture, "new bytes\x00\x02")
			r.write(diskGateKept, "old bytes\x00\x01")
			r.write("pkg/proto/golden_previous_test.go", readsKept)
			r.commit("change the entry layout")
			out, err := r.gate(version)
			if err == nil {
				t.Fatalf("gate passed a discriminator it cannot evaluate:\n%s", out)
			}
			if !strings.Contains(out, "cannot evaluate") {
				t.Errorf("failure does not say the discriminator cannot be evaluated:\n%s", out)
			}
		})
	}
}

// TestDiskFormatGate_RetainedOlderRecords pins that a release keeps reading
// the older layouts the last release still read: directories that release
// wrote can hold records it retained in those layouts, so every kept fixture
// at the tag stays kept, unchanged, and decoded by a passing test, whether or
// not the current fixture changed.
func TestDiskFormatGate_RetainedOlderRecords(t *testing.T) {
	t.Parallel()
	const (
		prev    = "v1.0.0-rc.3"
		version = "1.0.0-rc.4"
	)
	// released returns a repository whose tag prev keeps the rc.2 bytes and
	// a test that decodes them.
	released := func(t *testing.T) *diskGateRepo {
		r := newDiskGateRepo(t)
		r.change(true, readsKept)
		r.git("-c", "tag.gpgsign=false", "tag", prev)
		return r
	}

	t.Run("retained record still read passes", func(t *testing.T) {
		t.Parallel()
		r := released(t)
		r.commit("no layout change")
		if out, err := r.gateAt(prev, version); err != nil {
			t.Fatalf("gate failed with the retained record still read: %v\n%s", err, out)
		}
	})
	t.Run("retained record read through the shared fixture loader passes", func(t *testing.T) {
		t.Parallel()
		r := released(t)
		r.write("pkg/internal/golden/golden.go", readFile(t, filepath.Join(repoRoot, "pkg/internal/golden/golden.go")))
		r.write("pkg/proto/golden_previous_test.go", goldenLoaderReadsKept)
		r.commit("load the kept copy through pkg/internal/golden")
		if out, err := r.gateAt(prev, version); err != nil {
			t.Fatalf("gate failed with the retained record read through golden.Load: %v\n%s", err, out)
		}
	})
	t.Run("retained record read in a subtest of a file importing testing under an alias passes", func(t *testing.T) {
		t.Parallel()
		r := released(t)
		r.write("pkg/proto/golden_previous_test.go", aliasedTestingReadsKept)
		r.commit("import testing under an alias")
		if out, err := r.gateAt(prev, version); err != nil {
			t.Fatalf("gate failed with the retained record read under an aliased testing import: %v\n%s", err, out)
		}
	})
	t.Run("retained record read in a test handing t to a resolved local method passes", func(t *testing.T) {
		t.Parallel()
		r := released(t)
		r.write("pkg/proto/golden_previous_test.go", localMethodReadsKept)
		r.commit("check the decoded bytes through a local method")
		if out, err := r.gateAt(prev, version); err != nil {
			t.Fatalf("gate failed with t handed to a resolved local method: %v\n%s", err, out)
		}
	})
	t.Run("retained record read in a leaf test with an inline t.Cleanup callback passes", func(t *testing.T) {
		t.Parallel()
		r := released(t)
		r.write("pkg/proto/golden_previous_test.go", cleanupReadsKept)
		r.commit("report a cleanup error through t")
		if out, err := r.gateAt(prev, version); err != nil {
			t.Fatalf("gate failed with an inline t.Cleanup callback in the decoding test: %v\n%s", err, out)
		}
	})
	goldenSrc := readFile(t, filepath.Join(repoRoot, "pkg/internal/golden/golden.go"))
	for _, tc := range []struct {
		name  string
		files map[string]string
		test  string
	}{
		{"kept copy loaded through a name that shadows the golden import is refused",
			map[string]string{"pkg/proto/oldfixture/oldfixture.go": oldfixtureLoader}, shadowedLoaderReadsKept},
		{"kept copy loaded through another package at a path ending in /pkg/internal/golden is refused",
			map[string]string{"pkg/proto/pkg/internal/golden/golden.go": goldenSrc}, nestedLoaderReadsKept},
		{"kept copy loaded beside another golden function handed t is refused",
			map[string]string{"pkg/internal/golden/other.go": goldenOther}, otherGoldenCallReadsKept},
		{"kept copy decoded beside another package's method sharing a local function's name is refused",
			map[string]string{"pkg/proto/extharness/extharness.go": extHarness}, sameNameMethodReadsKept},
		{"kept copy decoded beside a local helper handing t to another package is refused",
			map[string]string{"pkg/proto/extharness/extharness.go": extHarness}, helperHandsTOffReadsKept},
		{"kept copy decoded beside a local alias of t handed to another package is refused",
			map[string]string{"pkg/proto/extharness/extharness.go": extHarness}, aliasHandsTOffReadsKept},
		{"kept copy decoded beside a local harness method handing its stored t to another package is refused",
			map[string]string{"pkg/proto/extharness/extharness.go": extHarness}, localHarnessReadsKept},
		{"kept copy decoded beside t stored through a slice sharing storage handed to another package is refused",
			map[string]string{"pkg/proto/extharness/extharness.go": extHarness}, sharedStorageReadsKept},
		{"kept copy decoded beside a harness's own Cleanup method on a value holding t is refused",
			map[string]string{"pkg/proto/extharness/extharness.go": extHarness}, harnessCleanupReadsKept},
		{"kept copy decoded beside an error a local helper wraps t in handed to another package is refused",
			map[string]string{"pkg/proto/extharness/extharness.go": extHarness}, errorHoldsTReadsKept},
		{"kept copy decoded beside a stored method value of a harness holding t is refused",
			map[string]string{"pkg/proto/extharness/extharness.go": extHarness}, methodValueReadsKept},
		{"kept copy decoded beside a wrapper of t handed to a local helper's testing.TB is refused",
			map[string]string{"pkg/proto/extharness/extharness.go": extHarness}, tbWrapperReadsKept},
		{"kept copy decoded beside a helper whose other build variant has a plain result is refused",
			map[string]string{"pkg/proto/extharness/extharness.go": extHarness, "pkg/proto/holder_variant_test.go": helperVariant}, buildVariantReadsKept},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			r := released(t)
			r.write("pkg/internal/golden/golden.go", goldenSrc)
			for rel, content := range tc.files {
				r.write(rel, content)
			}
			r.write("pkg/proto/golden_previous_test.go", tc.test)
			r.commit("load the kept copy through a call the gate does not exempt")
			out, err := r.gateAt(prev, version)
			if err == nil {
				t.Fatalf("gate passed with the kept copy loaded through a call it does not exempt:\n%s", out)
			}
			if want := "no test in pkg/proto names " + diskGateKept; !strings.Contains(out, want) {
				t.Errorf("failure is not the gate's refusal %q:\n%s", want, out)
			}
		})
	}
	for _, tc := range []struct {
		name string
		drop func(r *diskGateRepo)
	}{
		{"older decoder dropped with its kept copy fails", func(r *diskGateRepo) {
			r.git("rm", "-q", diskGateKept, "pkg/proto/golden_previous_test.go")
			r.write("pkg/proto/codec.go", rejectsOldCodec)
		}},
		{"older decoder dropped, kept copy left fails", func(r *diskGateRepo) {
			r.write("pkg/proto/codec.go", rejectsOldCodec)
		}},
		{"test of the kept copy removed fails", func(r *diskGateRepo) {
			r.git("rm", "-q", "pkg/proto/golden_previous_test.go")
		}},
		{"decode subtest skipped under a passing parent fails", func(r *diskGateRepo) {
			r.write("pkg/proto/golden_previous_test.go", subtestSkipsKept)
		}},
		{"decode subtest skipped behind a passing sibling of the same name fails", func(r *diskGateRepo) {
			r.write("pkg/proto/golden_previous_test.go", siblingShadowsKept)
		}},
		{"nested decode subtest skipped behind a passing '/' subtest of the same full name fails", func(r *diskGateRepo) {
			r.write("pkg/proto/golden_previous_test.go", flatShadowsNested)
		}},
		{"'/' decode subtest skipped behind passing nested subtests of the same full name fails", func(r *diskGateRepo) {
			r.write("pkg/proto/golden_previous_test.go", nestedShadowsFlat)
		}},
		{"'/' decode subtest skipped behind a passing child of a generated parent suffix fails", func(r *diskGateRepo) {
			r.write("pkg/proto/golden_previous_test.go", generatedParentShadows)
		}},
		{"decode subtest with an empty name skipped behind a passing \"#00\" subtest fails", func(r *diskGateRepo) {
			r.write("pkg/proto/golden_previous_test.go", numberShadowsEmpty)
		}},
		{"\"#00\" decode subtest skipped behind a passing subtest with an empty name fails", func(r *diskGateRepo) {
			r.write("pkg/proto/golden_previous_test.go", emptyShadowsNumber)
		}},
		{"decode subtest skipped behind a passing subtest a helper starts fails", func(r *diskGateRepo) {
			r.write("pkg/proto/golden_previous_test.go", helperShadowsKept)
		}},
		{"decode subtest skipped behind a passing subtest a local closure starts fails", func(r *diskGateRepo) {
			r.write("pkg/proto/golden_previous_test.go", closureShadowsKept)
		}},
		{"decode subtest skipped behind a passing subtest started on an outer t fails", func(r *diskGateRepo) {
			r.write("pkg/proto/golden_previous_test.go", outerTShadowsKept)
		}},
		{"decode subtest skipped behind a passing subtest a helper handed as a value starts fails", func(r *diskGateRepo) {
			r.write("pkg/proto/golden_previous_test.go", starterValueShadowsKept)
		}},
		{"decode subtest skipped behind a passing subtest started on an outer t under a computed name fails", func(r *diskGateRepo) {
			r.write("pkg/proto/golden_previous_test.go", computedShadowsKept)
		}},
		{"decode subtest a helper starts skipped under a parent that names the kept copy fails", func(r *diskGateRepo) {
			r.write("pkg/proto/golden_previous_test.go", helperSubtestSkipsKept)
		}},
		{"external decode subtest skipped behind a passing internal subtest of the same name fails", func(r *diskGateRepo) {
			r.write("pkg/proto/golden_previous_test.go", externalSkipsKept)
			r.write("pkg/proto/shadow_internal_test.go", internalShadowsExternal)
		}},
		{"kept copy rewritten fails", func(r *diskGateRepo) {
			r.write(diskGateKept, "new bytes\x00\x09")
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			r := released(t)
			tc.drop(r)
			r.commit("drop the older layout")
			out, err := r.gateAt(prev, version)
			if err == nil {
				t.Fatalf("gate passed with the %s record no longer read:\n%s", diskGateBaseline, out)
			}
			if !strings.Contains(out, diskGateKept) {
				t.Errorf("failure does not name %s:\n%s", diskGateKept, out)
			}
		})
	}
}

// wireOnlyFixtures are the pinned layouts only the wire gate guards: they are
// never persisted.
var wireOnlyFixtures = []string{
	"pkg/proto/testdata/golden/message.bin",
	"pkg/proto/testdata/golden/messagebatch.bin",
	"pkg/proto/testdata/golden/snapshotchunk.bin",
}

const wireOnlyFixtureDir = "pkg/internal/transport/testdata/golden/"

// TestDiskFormatGate_ListMatchesPinnedLayouts pins that the gate's fixture
// list is exactly the non-wire rows of the pinned layouts table, and that
// every listed fixture exists.
func TestDiskFormatGate_ListMatchesPinnedLayouts(t *testing.T) {
	doc := readFile(t, filepath.Join(repoRoot, "docs/compatibility/engineering.md"))
	all, err := pinnedLayoutFixtures(doc)
	if err != nil {
		t.Fatalf("engineering.md: %v", err)
	}
	var want []string
	for _, f := range all {
		if slices.Contains(wireOnlyFixtures, f) || strings.HasPrefix(f, wireOnlyFixtureDir) {
			continue
		}
		want = append(want, f)
	}
	if len(want) == 0 {
		t.Fatal("no disk fixtures parsed from engineering.md")
	}

	cmd := exec.CommandContext(t.Context(), "bash", diskGateScript, "--list")
	cmd.Dir = repoRoot
	out, err := cmd.Output()
	if err != nil {
		t.Fatalf("%s --list: %v", diskGateScript, err)
	}
	got := strings.Fields(string(out))
	slices.Sort(got)
	slices.Sort(want)
	if !slices.Equal(got, want) {
		t.Errorf("%s lists:\n%s\nengineering.md's non-wire rows are:\n%s", diskGateScript, strings.Join(got, "\n"), strings.Join(want, "\n"))
	}
	for _, f := range got {
		if _, err := os.Stat(filepath.Join(repoRoot, f)); err != nil {
			t.Errorf("listed fixture %s: %v", f, err)
		}
	}
}

// pinnedLayoutsHeading is the heading of the table in
// docs/compatibility/engineering.md that lists every pinned layout.
const pinnedLayoutsHeading = "## Pinned layouts and their golden fixtures"

// pinnedFixtureCell is the Fixture cell a row of the pinned layouts table must
// hold: one `.bin` path under a testdata/golden/ directory.
var pinnedFixtureCell = regexp.MustCompile("^`([^`]*/testdata/golden/[^`/]+\\.bin)`$")

// pinnedLayoutFixtures returns the Fixture cell, the last one, of every data
// row of the pinned layouts table in doc, in table order. A data row whose
// Fixture cell is not a `.bin` path under a testdata/golden/ directory is an
// error, so no row escapes the release gates' lists in silence, as is a table
// with no data row.
func pinnedLayoutFixtures(doc string) ([]string, error) {
	_, section, ok := strings.Cut(doc, pinnedLayoutsHeading)
	if !ok {
		return nil, fmt.Errorf("no %q table", pinnedLayoutsHeading)
	}
	if end := strings.Index(section, "\n#"); end >= 0 {
		section = section[:end]
	}
	var fixtures []string
	rows := 0
	for _, line := range strings.Split(section, "\n") {
		line = strings.TrimSpace(line)
		if rows == 0 && !strings.HasPrefix(line, "|") {
			// Prose before the table.
			continue
		}
		if line == "" {
			// The table ends at the first blank line; prose may follow.
			break
		}
		// From its first line to the next blank line, every line of the table
		// starts with a pipe: a row without one would otherwise be skipped,
		// and its fixture never compared.
		if !strings.HasPrefix(line, "|") {
			return nil, fmt.Errorf("line %q of the %q table does not start with |", line, pinnedLayoutsHeading)
		}
		rows++
		// Row 1 is the header and row 2 the delimiter row. A header without a
		// leading pipe would make the delimiter row look like the header and
		// the first data row like the delimiter; the check below refuses it.
		if rows == 1 {
			continue
		}
		if rows == 2 {
			if strings.Trim(line, "|-: ") != "" {
				return nil, fmt.Errorf("line %q of the %q table is not the delimiter row (is the header missing its leading |?)",
					line, pinnedLayoutsHeading)
			}
			continue
		}
		cells := strings.Split(strings.TrimSuffix(line, "|"), "|")
		last := strings.TrimSpace(cells[len(cells)-1])
		m := pinnedFixtureCell.FindStringSubmatch(last)
		if m == nil || !strings.HasSuffix(line, "|") {
			return nil, fmt.Errorf("row %q: the Fixture cell is not a `.bin` path under a testdata/golden/ directory", line)
		}
		fixtures = append(fixtures, m[1])
	}
	if len(fixtures) == 0 {
		return nil, fmt.Errorf("the %q table has no data row", pinnedLayoutsHeading)
	}
	return fixtures, nil
}

// TestPinnedLayoutFixtures_RefusesUnpinnedRow pins that a row of the pinned
// layouts table whose Fixture cell is not a golden `.bin` file fails the
// parse instead of being skipped.
func TestPinnedLayoutFixtures_RefusesUnpinnedRow(t *testing.T) {
	head := pinnedLayoutsHeading + "\n\nText.\n\n| Layout | Encoder | Decoder | Fixture |\n|---|---|---|---|\n" +
		"| a | `enc` | `dec` | `pkg/a/testdata/golden/a.bin` |\n"
	got, err := pinnedLayoutFixtures(head + "\n## Next\n| x | y | z | `w.golden` |\n")
	if err != nil || !slices.Equal(got, []string{"pkg/a/testdata/golden/a.bin"}) {
		t.Fatalf("well-formed table: got %v, %v", got, err)
	}
	for name, row := range map[string]string{
		"golden suffix":    "| b | `enc` | `dec` | `pkg/b/testdata/golden/b.golden` |",
		"not under golden": "| b | `enc` | `dec` | `pkg/b/testdata/b.bin` |",
		"no code span":     "| b | `enc` | `dec` | pkg/b/testdata/golden/b.bin |",
		"empty cell":       "| b | `enc` | `dec` | |",
		"two paths":        "| b | `enc` | `dec` | `pkg/b/testdata/golden/b.bin`, `pkg/b/testdata/golden/c.bin` |",
		"unterminated row": "| b | `enc` | `dec` | `pkg/b/testdata/golden/b.bin`",
	} {
		if got, err := pinnedLayoutFixtures(head + row + "\n"); err == nil {
			t.Errorf("%s: row %q parsed as %v, want an error", name, row, got)
		}
	}
	if _, err := pinnedLayoutFixtures("# Doc\n"); err == nil {
		t.Error("a document without the table parsed")
	}
	// Every line of the table starts with a pipe, and its second line is the
	// delimiter row: otherwise a row is skipped, or a data row taken for the
	// delimiter, and its fixture is never compared.
	for name, doc := range map[string]string{
		"row without the leading pipe": head + "b | `enc` | `dec` | `pkg/b/testdata/golden/b.bin` |\n",
		"row without both outer pipes": head + "b | `enc` | `dec` | `pkg/b/testdata/golden/b.bin`\n",
		"header without the leading pipe": pinnedLayoutsHeading + "\n\nLayout | Encoder | Decoder | Fixture |\n|---|---|---|---|\n" +
			"| a | `enc` | `dec` | `pkg/a/testdata/golden/a.bin` |\n" +
			"| b | `enc` | `dec` | `pkg/b/testdata/golden/b.bin` |\n",
	} {
		if got, err := pinnedLayoutFixtures(doc); err == nil {
			t.Errorf("%s: parsed as %v, want an error", name, got)
		}
	}
	got, err = pinnedLayoutFixtures(head + "\nProse after the table | with a pipe.\n")
	if err != nil || !slices.Equal(got, []string{"pkg/a/testdata/golden/a.bin"}) {
		t.Errorf("prose after a blank line: got %v, %v", got, err)
	}
}

// TestDiskFormatGate_DiscriminatorsDeclared pins that every fixture the gate
// lists has at least one discriminator in its table, and that each one is
// declared in the file the table names, so the version-bump check compares a
// real declaration.
func TestDiskFormatGate_DiscriminatorsDeclared(t *testing.T) {
	run := func(arg string) string {
		cmd := exec.CommandContext(t.Context(), "bash", diskGateScript, arg)
		cmd.Dir = repoRoot
		out, err := cmd.Output()
		if err != nil {
			t.Fatalf("%s %s: %v", diskGateScript, arg, err)
		}
		return string(out)
	}
	covered := map[string]bool{}
	for _, line := range strings.Split(strings.TrimSpace(run("--discriminators")), "\n") {
		f := strings.Fields(line)
		if len(f) != 3 {
			t.Fatalf("malformed discriminator line %q", line)
		}
		covered[f[0]] = true
		src := readFile(t, filepath.Join(repoRoot, f[1]))
		decl := regexp.MustCompile(`(?m)^\s*(const\s+)?` + regexp.QuoteMeta(f[2]) + `(\s+[A-Za-z0-9_.]+)?\s*=`)
		if !decl.MatchString(src) {
			t.Errorf("%s: %s declares no %s", f[0], f[1], f[2])
		}
	}
	for _, f := range strings.Fields(run("--list")) {
		if !covered[f] {
			t.Errorf("%s has no discriminator in the gate's table", f)
		}
	}

	// The bump check compares evaluated values, so every discriminator must
	// evaluate at HEAD: an integer (n:<decimal>) or a string (s:<text>).
	declared := strings.Split(strings.TrimSpace(run("--discriminators")), "\n")
	values := strings.Split(strings.TrimSpace(run("--values")), "\n")
	if len(values) != len(declared) {
		t.Fatalf("--values prints %d lines, --discriminators %d", len(values), len(declared))
	}
	value := regexp.MustCompile(`^(n:[0-9]+|s:\S+)$`)
	for i, line := range values {
		f := strings.Fields(line)
		if len(f) != 4 || strings.Join(f[:3], " ") != declared[i] || !value.MatchString(f[3]) {
			t.Errorf("--values line %q does not evaluate %q", line, declared[i])
		}
	}
}

// TestDiskFormatGate_ReleaseWireGateRunsIt pins that release-wire-gate runs
// the disk gate right after the wire gate, against the same baseline tag.
func TestDiskFormatGate_ReleaseWireGateRunsIt(t *testing.T) {
	mk := readFile(t, filepath.Join(repoRoot, "Makefile"))
	_, body, ok := strings.Cut(mk, "\nrelease-wire-gate = ")
	if !ok {
		t.Fatal("Makefile defines no release-wire-gate")
	}
	if end := strings.Index(body, "\n\n"); end >= 0 {
		body = body[:end]
	}
	wire := regexp.MustCompile(`bash scripts/check-wire-version\.sh "\$\$tag"`).FindStringIndex(body)
	disk := regexp.MustCompile(`bash scripts/check-disk-format\.sh "\$\$tag"`).FindStringIndex(body)
	if wire == nil {
		t.Fatal("release-wire-gate does not run check-wire-version.sh against $$tag")
	}
	if disk == nil {
		t.Fatal("release-wire-gate does not run check-disk-format.sh against $$tag, the wire gate's baseline")
	}
	if disk[0] < wire[1] {
		t.Error("release-wire-gate runs the disk gate before the wire gate")
	}
}

// TestFormatVersioningDocsAgree pins that the architecture page and the
// upgrade guide follow the one format versioning rule (#1505): neither pins
// the wire version until v1.0.0 or the first stable release, and the upgrade
// procedure keeps the data directories across a v1.0.0-rc.2 or later upgrade
// from the release before it, citing the rule.
func TestFormatVersioningDocsAgree(t *testing.T) {
	for _, tc := range []struct{ doc, stale string }{
		{"docs/compatibility/architecture.md", "every format version stays at its current value"},
		{"docs/compatibility/architecture.md", "The pinning rule above ends when v1 ships"},
	} {
		if strings.Contains(readFile(t, filepath.Join(repoRoot, tc.doc)), tc.stale) {
			t.Errorf("%s still says %q, against the format versioning rule", tc.doc, tc.stale)
		}
	}

	arch := readFile(t, filepath.Join(repoRoot, "docs/compatibility/architecture.md"))
	_, rule, ok := strings.Cut(arch, "\n## Format versioning\n")
	if !ok {
		t.Fatal("architecture.md has no Format versioning section")
	}
	rule, _, _ = strings.Cut(rule, "\n## ")
	for _, want := range []string{"since v1.0.0-rc.1", "From v1.0.0-rc.2 on, the next candidate reads what the last one wrote", "keeps every node's data directories", "version bump", "decodes them"} {
		if !strings.Contains(rule, want) {
			t.Errorf("the format versioning rule does not say %q", want)
		}
	}

	user := readFile(t, filepath.Join(repoRoot, "docs/compatibility/user.md"))
	_, steps, ok := strings.Cut(user, "A whole-cluster cold upgrade works at every boundary.")
	if !ok {
		t.Fatal("user.md has no upgrade procedure")
	}
	steps, _, _ = strings.Cut(steps, "\n6. ")
	_, backup, ok := strings.Cut(steps, "\n1. ")
	if !ok {
		t.Fatal("user.md's upgrade procedure has no step 1")
	}
	backup, _, _ = strings.Cut(backup, "\n2. ")
	// The barrier runs on the source binary, v1.0.0-rc.1 included, which
	// has RequestState.Result but no Wait; the scratch restore must not
	// share a DataDir with production or the source replica.
	for _, want := range []string{"committed index", "has applied", "covers the committed index", "RequestState.Result()", "deadline", "`Release`", "no error", "every `Config.DataDir` on scratch paths"} {
		if !strings.Contains(backup, want) {
			t.Errorf("user.md step 1 does not say %q:\n%s", want, backup)
		}
	}
	if strings.Contains(backup, "(`RequestState.Wait`)") {
		t.Errorf("user.md step 1 waits with RequestState.Wait, which v1.0.0-rc.1 lacks:\n%s", backup)
	}
	_, wipe, ok := strings.Cut(steps, "\n5. ")
	if !ok {
		t.Fatal("user.md's upgrade procedure has no step 5")
	}
	// A shard tree left in place under a Config.DataDir fails the import
	// after the WAL is gone, so the restore goes to a fresh DataDir by
	// default, and in place only the shard's own tree is deleted: a DataDir
	// can be a shared root holding other data, so it is never emptied whole.
	for _, want := range []string{"ImportSnapshotDirExistsError", "shared storage root", "fresh, dedicated, empty `DataDir`", "`<DataDir>/shard-<ShardID>`"} {
		if !strings.Contains(wipe, want) {
			t.Errorf("user.md step 5 does not say %q:\n%s", want, wipe)
		}
	}
	if strings.Contains(wipe, "`Config.DataDir` that lies outside them") {
		t.Errorf("user.md step 5 still wipes a whole Config.DataDir:\n%s", wipe)
	}
	_, keep, ok := strings.Cut(steps, "\n4. ")
	if !ok {
		t.Fatal("user.md's upgrade procedure has no step 4")
	}
	keep, _, _ = strings.Cut(keep, "\n5. ")
	for _, want := range []string{"Keep the data directories", "v1.0.0-rc.2", "architecture.md#format-versioning"} {
		if !strings.Contains(keep, want) {
			t.Errorf("user.md step 4 does not say %q:\n%s", want, keep)
		}
	}
}
