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

//go:build unix

package transport

import (
	"net"
	"runtime"
	"testing"

	"golang.org/x/sys/unix"
)

// errAddrInUse is the error a bind to an address another socket holds fails
// with.
const errAddrInUse = unix.EADDRINUSE

// TestStart_AppliesListenerSockopts verifies that the socket Start binds
// carries at least the configured SO_RCVBUF and SO_SNDBUF and does NOT carry
// SO_REUSEADDR, which on Linux would let another socket that sets it share the
// listener's address (see sockopt_unix.go). The kernel may round a buffer size
// up (Linux doubles it) and quic-go may raise the receive buffer further, so
// the buffers are checked as floors.
func TestStart_AppliesListenerSockopts(t *testing.T) {
	const bufSize = 64 * 1024
	got := listenerSockopts(t, bufSize, map[string]int{
		"SO_REUSEADDR": unix.SO_REUSEADDR,
		"SO_RCVBUF":    unix.SO_RCVBUF,
		"SO_SNDBUF":    unix.SO_SNDBUF,
	}, func(fd uintptr, opt int) (int, error) {
		return unix.GetsockoptInt(int(fd), unix.SOL_SOCKET, opt)
	})

	if got["SO_REUSEADDR"] != 0 {
		t.Error("SO_REUSEADDR is set on the listener socket")
	}
	if got["SO_RCVBUF"] < bufSize {
		t.Errorf("SO_RCVBUF = %d, want >= %d", got["SO_RCVBUF"], bufSize)
	}
	if got["SO_SNDBUF"] < bufSize {
		t.Errorf("SO_SNDBUF = %d, want >= %d", got["SO_SNDBUF"], bufSize)
	}
}

// TestSetListenerSockopts_AppliesEachBuffer verifies that each buffer size
// reaches its own socket option. The sizes differ so that swapping them shows.
func TestSetListenerSockopts_AppliesEachBuffer(t *testing.T) {
	const (
		recvBuf = 32 * 1024
		sendBuf = 48 * 1024
	)
	conn, err := net.ListenUDP("udp4", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatalf("ListenUDP: %v", err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	raw, err := conn.SyscallConn()
	if err != nil {
		t.Fatalf("SyscallConn: %v", err)
	}

	var gotRecv, gotSend int
	var recvErr, sendErr error
	if err := raw.Control(func(fd uintptr) {
		setListenerSockopts(fd, recvBuf, sendBuf)
		gotRecv, recvErr = unix.GetsockoptInt(int(fd), unix.SOL_SOCKET, unix.SO_RCVBUF)
		gotSend, sendErr = unix.GetsockoptInt(int(fd), unix.SOL_SOCKET, unix.SO_SNDBUF)
	}); err != nil {
		t.Fatalf("Control: %v", err)
	}
	if recvErr != nil || sendErr != nil {
		t.Fatalf("getsockopt: SO_RCVBUF: %v, SO_SNDBUF: %v", recvErr, sendErr)
	}

	if runtime.GOOS == "linux" {
		// Linux reports double the size it was given.
		if gotRecv != 2*recvBuf {
			t.Errorf("SO_RCVBUF = %d, want %d", gotRecv, 2*recvBuf)
		}
		if gotSend != 2*sendBuf {
			t.Errorf("SO_SNDBUF = %d, want %d", gotSend, 2*sendBuf)
		}
		return
	}
	if gotRecv < recvBuf {
		t.Errorf("SO_RCVBUF = %d, want >= %d", gotRecv, recvBuf)
	}
	if gotSend < sendBuf {
		t.Errorf("SO_SNDBUF = %d, want >= %d", gotSend, sendBuf)
	}
}
