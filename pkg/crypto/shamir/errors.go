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

import "fmt"

// SplitError is returned when splitting a secret fails.
type SplitError struct {
	Reason string
}

// Error implements the error interface.
func (e *SplitError) Error() string {
	return fmt.Sprintf("quicraft/shamir: split failed: %s", e.Reason)
}

// CombineError is returned when combining shares fails.
type CombineError struct {
	Reason string
}

// Error implements the error interface.
func (e *CombineError) Error() string {
	return fmt.Sprintf("quicraft/shamir: combine failed: %s", e.Reason)
}

// ProtectedMemoryError is returned when locked memory could not be allocated,
// frozen or opened. Typically the kernel refused an mlock because
// RLIMIT_MEMLOCK is exhausted, or the allocator given to a ...With call refused
// the admission because its budget is.
//
// It is deliberately NOT a ValidationError. The distinction is an ownership
// contract, not cosmetics: a ValidationError from NewProtectedShare leaves the
// caller's value untouched, whereas by the time this can be returned the value
// has already been WIPED — go-enclave's constructor wipes its source before it
// reports a refused lock. A caller that could not tell them apart would retry a
// legitimate-looking failure with a buffer that is now zeroes.
//
// A source go-enclave cannot write is the one refusal that wipes nothing, so it
// is never reported as this type: NewProtectedShare returns
// [github.com/jeremyhahn/go-enclave.ErrSourceReadOnly] itself, with the value left as it was.
//
// It does not say that the input was wrong. The host, container or allocator
// budget being out of locked memory is one cause. Another is an allocator whose
// memory lacks a capability the call needs
// ([github.com/jeremyhahn/go-enclave.CapabilityError]), where no higher limit
// helps. Op and the wrapped Err tell them apart.
type ProtectedMemoryError struct {
	// Op names the operation that was refused, for diagnosis.
	Op string
	// Err is the underlying refusal from go-enclave.
	Err error
}

// Error implements the error interface.
func (e *ProtectedMemoryError) Error() string {
	return fmt.Sprintf("quicraft/shamir: %s: locked memory unavailable: %v", e.Op, e.Err)
}

// Unwrap exposes the allocator's own error, so errors.Is reaches go-enclave's
// sentinels.
func (e *ProtectedMemoryError) Unwrap() error { return e.Err }

// ValidationError is returned when share validation fails.
type ValidationError struct {
	Field  string
	Reason string
}

// Error implements the error interface.
func (e *ValidationError) Error() string {
	return fmt.Sprintf("quicraft/shamir: validation failed for %s: %s", e.Field, e.Reason)
}
