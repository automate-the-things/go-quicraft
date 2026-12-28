// Copyright 2026 Jeremy Hahn
// SPDX-License-Identifier: Apache-2.0

package shamir

import (
	"bytes"
	"encoding/base64"
	"encoding/json"
	"errors"
	"strings"
	"testing"
)

// wipeContractReader fills every buffer it is given with a non-zero byte and
// keeps the buffer itself, so a test can read it after the caller is done.
type wipeContractReader struct {
	kept [][]byte
}

func (r *wipeContractReader) Read(p []byte) (int, error) {
	for i := range p {
		p[i] = 0x5a
	}
	r.kept = append(r.kept, p)
	return len(p), nil
}

// TestSplitBytes_WipesCoefficientScratch checks that the buffer of random
// coefficients is zero when SplitBytes returns: with one share, the
// coefficients give the secret.
func TestSplitBytes_WipesCoefficientScratch(t *testing.T) {
	reader := &wipeContractReader{}
	t.Cleanup(testOnlyRandReader(reader))

	shares, err := SplitBytes([]byte("k"), 3, 5)
	if err != nil {
		t.Fatalf("SplitBytes: %v", err)
	}
	if len(shares) != 5 {
		t.Fatalf("SplitBytes returned %d shares, want 5", len(shares))
	}
	// One secret byte with threshold 3 takes two coefficients.
	if len(reader.kept) != 1 || len(reader.kept[0]) != 2 {
		t.Fatalf("SplitBytes read its coefficients into %d buffers (%v), want one of 2 bytes",
			len(reader.kept), reader.kept)
	}
	if !bytes.Equal(reader.kept[0], make([]byte, 2)) {
		t.Fatalf("the coefficient buffer holds %x after SplitBytes returned, want zeros", reader.kept[0])
	}
}

// wipeContractProbe calls its function when the decoder reaches its key, so a
// test can look at the other fields in the middle of a decode.
type wipeContractProbe func()

func (p wipeContractProbe) UnmarshalJSON([]byte) error {
	p()
	return nil
}

// wipeContractValue returns the base64 value of a share with index x and n
// payload bytes.
func wipeContractValue(x byte, n int) string {
	return base64.StdEncoding.EncodeToString(append([]byte{shareFormatVersion, x}, bytes.Repeat([]byte{0x77}, n)...))
}

// TestRawShareValue_WipesTheHeldBufferBeforeTakingTheNext keeps the buffer of
// the first value of a document and reads it when the decode is done.
func TestRawShareValue_WipesTheHeldBufferBeforeTakingTheNext(t *testing.T) {
	first := wipeContractValue(1, 40)
	for _, tt := range []struct{ name, second string }{
		{"longer second value", `"` + wipeContractValue(1, 4000) + `"`},
		{"shorter second value", `"` + wipeContractValue(1, 1) + `"`},
		{"null second value", `null`},
	} {
		t.Run(tt.name, func(t *testing.T) {
			var kept []byte
			var aux struct {
				Value rawShareValue     `json:"value"`
				Probe wipeContractProbe `json:"probe"`
			}
			aux.Probe = func() { kept = aux.Value }
			doc := `{"value":"` + first + `","probe":0,"value":` + tt.second + `}`
			if err := json.Unmarshal([]byte(doc), &aux); err != nil {
				t.Fatalf("Unmarshal: %v", err)
			}
			if len(kept) != len(first)+2 {
				t.Fatalf("the probe kept a buffer of %d bytes, want %d", len(kept), len(first)+2)
			}
			if string(aux.Value) != tt.second {
				t.Fatalf("the decoded value is %q, want %q", aux.Value, tt.second)
			}
			// A second value that fits is written over the start of the buffer.
			rest := kept
			if &aux.Value[0] == &kept[0] {
				rest = kept[len(aux.Value):]
			}
			if !bytes.Equal(rest, make([]byte, len(rest))) {
				t.Fatalf("the first buffer still holds %q, want zeros", rest)
			}
		})
	}
}

// TestShareObject_DecodeWipesTheValueOnEveryPath reads the value buffer after
// decode returned, for a share that is built and for one refused by the JSON
// decoder, by the header check or by the value check.
func TestShareObject_DecodeWipesTheValueOnEveryPath(t *testing.T) {
	value := wipeContractValue(1, 40)
	for _, tt := range []struct {
		name, doc string
		wantErr   bool
	}{
		{"accepted", `{"index":1,"threshold":2,"total":3,"value":"` + value + `"}`, false},
		{"wrong type after the value", `{"value":"` + value + `","index":"1","threshold":2,"total":3}`, true},
		{"wrong type before the value", `{"index":"1","threshold":2,"total":3,"value":"` + value + `"}`, true},
		{"header refused", `{"index":9,"threshold":2,"total":3,"value":"` + value + `"}`, true},
		{"value refused", `{"index":1,"threshold":2,"total":3,"value":"` + value + `!"}`, true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			var aux shareObject
			share, err := aux.decode(nil, []byte(tt.doc))
			if share != nil {
				defer share.Destroy()
			}
			if (err != nil) != tt.wantErr {
				t.Fatalf("decode returned error %v, want an error: %t", err, tt.wantErr)
			}
			if len(aux.Value) < len(value)+2 {
				t.Fatalf("the value buffer has %d bytes, want at least %d: the decode did not reach it",
					len(aux.Value), len(value)+2)
			}
			if !bytes.Equal(aux.Value, make([]byte, len(aux.Value))) {
				t.Fatalf("the value buffer holds %q after decode returned, want zeros", aux.Value)
			}
		})
	}
}

// TestUnmarshalShareSet_NullMissingAndRepeatedValue pins the result, and the
// price in locked memory, of an element whose value is null, absent or given
// more than once: the last value counts.
func TestUnmarshalShareSet_NullMissingAndRepeatedValue(t *testing.T) {
	const notString = "share 0: quicraft/shamir: validation failed for value: must be a JSON string"
	short, long := wipeContractValue(1, 1), wipeContractValue(1, 2*lockedBytes(1))
	// The padding makes the price of a whole element differ from one page.
	head := `{"index":1,"threshold":2,"total":3,"metadata":{"pad":"` + strings.Repeat("p", 2*lockedBytes(1)) + `"}`
	missing := head + `}`
	for _, tt := range []struct {
		name, elem string
		wantValue  string
		wantReason string
		wantPrice  int
	}{
		{"null", head + `,"value":null}`, "", notString, lockedBytes(2)},
		{"missing", missing, "", notString, lockedBytes(len(missing))},
		{"short then long", head + `,"value":"` + short + `","value":"` + long + `"}`, long, "", lockedBytes(len(long))},
		{"long then short", head + `,"value":"` + long + `","value":"` + short + `"}`, short, "", lockedBytes(len(short))},
		{"value then null", head + `,"value":"` + short + `","value":null}`, "", notString, lockedBytes(2)},
		{"null then value", head + `,"value":null,"value":"` + short + `"}`, short, "", lockedBytes(len(short))},
	} {
		t.Run(tt.name, func(t *testing.T) {
			if got := elementLockedBytes(json.RawMessage(tt.elem)); got != tt.wantPrice {
				t.Errorf("elementLockedBytes = %d, want %d", got, tt.wantPrice)
			}
			shares, err := UnmarshalShareSet([]byte(`[` + tt.elem + `]`))
			for _, share := range shares {
				defer share.Destroy()
			}
			if tt.wantReason != "" {
				var ve *ValidationError
				if !errors.As(err, &ve) || ve.Field != "shares" || ve.Reason != tt.wantReason {
					t.Fatalf("UnmarshalShareSet returned %v, want a ValidationError on shares: %s", err, tt.wantReason)
				}
				return
			}
			if err != nil {
				t.Fatalf("UnmarshalShareSet: %v", err)
			}
			if len(shares) != 1 || string(valueCopy(shares[0])) != tt.wantValue {
				t.Fatalf("UnmarshalShareSet returned %d shares, or a value that is not the last one", len(shares))
			}
		})
	}
}
