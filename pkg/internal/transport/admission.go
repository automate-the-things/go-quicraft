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

package transport

import (
	"context"
	"errors"
	"log/slog"
	"net"

	"github.com/quic-go/quic-go"

	"github.com/jeremyhahn/go-quicraft/pkg/internal/supervise"
)

// errAdmissionCheckEnded refuses a connection whose admission check ended in
// a panic or runtime.Goexit instead of an answer.
var errAdmissionCheckEnded = errors.New("transport: the admission check ended without an answer")

// admitConnection is the quic.Transport.ConnContext callback of a transport
// with an admission check. quic-go calls it for a new inbound connection
// before it creates the connection or starts TLS, and answers an error with
// CONNECTION_REFUSED. It returns ctx unchanged for an admitted connection.
func (t *QUICTransport) admitConnection(ctx context.Context, info *quic.ClientInfo) (context.Context, error) {
	if err := t.runAdmissionCheck(info.RemoteAddr); err != nil {
		return nil, err
	}
	return ctx, nil
}

// runAdmissionCheck returns the admission check's answer for remote. The
// check runs on a goroutine of its own while the caller waits: the caller is
// the one goroutine quic-go accepts connections on, and a runtime.Goexit
// there would end it for good. A check that panics or calls runtime.Goexit
// refuses the connection, with one log line per protocolViolationLogInterval.
func (t *QUICTransport) runAdmissionCheck(remote net.Addr) error {
	answer := make(chan error, 1)
	go func() {
		err := errAdmissionCheckEnded
		returned := false
		defer func() {
			cause, abnormal := supervise.ClassifyExit(recover(), returned)
			answer <- err
			if abnormal && LogSampled(&t.lastAdmissionCheckLog, protocolViolationLogInterval) {
				supervise.LogContained(func() {
					slog.Error("transport: admission check ended abnormally, connection refused",
						"remote", remote,
						"cause", cause,
						"rate_limit", protocolViolationLogInterval,
					)
				})
			}
		}()
		err = t.cfg.AdmissionCheck.AdmitConnection(remote)
		returned = true
	}()
	return <-answer
}
