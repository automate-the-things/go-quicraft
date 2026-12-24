// Copyright 2026 Jeremy Hahn
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package shamir

import (
	"bytes"
	"errors"
	"testing"
)

// A share value with a trailing line break combines through CombineBytes,
// whose decoder skips '\r' and '\n', and is refused by NewProtectedShare, whose
// value must be the bare standard alphabet. Both behaviours are documented on
// CombineBytes and isStandardBase64; this pins them so neither drifts silently.
func TestShareValue_TrailingLineBreak(t *testing.T) {
	secret := []byte("line break test secret")
	values := splitValues(t, secret, 2, 3)

	for _, suffix := range []string{"\n", "\r\n"} {
		withBreak := append(bytes.Clone(values[0]), suffix...)

		got, err := CombineBytes([][]byte{withBreak, bytes.Clone(values[1])}, 2)
		if err != nil {
			t.Fatalf("CombineBytes with a %q-terminated value: %v, want nil", suffix, err)
		}
		if !bytes.Equal(got, secret) {
			t.Fatalf("CombineBytes with a %q-terminated value returned the wrong secret", suffix)
		}

		share, err := NewProtectedShare(1, 2, 3, bytes.Clone(withBreak))
		if share != nil {
			share.Destroy()
		}
		var ve *ValidationError
		if !errors.As(err, &ve) {
			t.Fatalf("NewProtectedShare with a %q-terminated value = %v, want a *ValidationError", suffix, err)
		}
		if ve.Field != "value" {
			t.Fatalf("NewProtectedShare with a %q-terminated value: Field = %q, want \"value\"", suffix, ve.Field)
		}
	}
}


// A share value with line breaks inside it, padded so its length stays a
// multiple of four, combines through CombineBytes and is refused by
// NewProtectedShare. The length alone cannot decide this case: only the
// character check of isStandardBase64 refuses it.
func TestShareValue_EmbeddedLineBreaks(t *testing.T) {
	secret := []byte("embedded line break test secret")
	values := splitValues(t, secret, 2, 3)

	for _, breaks := range []string{"\n\n\n\n", "\r\n\r\n", "\r\r\r\r"} {
		v := values[0]
		withBreaks := make([]byte, 0, len(v)+len(breaks))
		withBreaks = append(withBreaks, v[:4]...)
		withBreaks = append(withBreaks, breaks...)
		withBreaks = append(withBreaks, v[4:]...)
		if len(withBreaks)%4 != 0 {
			t.Fatalf("value with %q has length %d, want a multiple of four", breaks, len(withBreaks))
		}

		got, err := CombineBytes([][]byte{bytes.Clone(withBreaks), bytes.Clone(values[1])}, 2)
		if err != nil {
			t.Fatalf("CombineBytes with %q inside a value: %v, want nil", breaks, err)
		}
		if !bytes.Equal(got, secret) {
			t.Fatalf("CombineBytes with %q inside a value returned the wrong secret", breaks)
		}

		share, err := NewProtectedShare(1, 2, 3, bytes.Clone(withBreaks))
		if share != nil {
			share.Destroy()
		}
		var ve *ValidationError
		if !errors.As(err, &ve) {
			t.Fatalf("NewProtectedShare with %q inside a value = %v, want a *ValidationError", breaks, err)
		}
		if ve.Field != "value" {
			t.Fatalf("NewProtectedShare with %q inside a value: Field = %q, want \"value\"", breaks, ve.Field)
		}
	}
}
