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

// Command nextwirewindow is an ordinary executable, not a test binary, that
// calls NewHost with WithNextWireWindow. TestWithNextWireWindow_RefusedInOrdinaryBinary
// builds and runs it: the real test-binary detector must refuse the option
// with the typed error before either data directory is created.
//
// Usage: nextwirewindow <root>. It exits 0 when NewHost refused the option
// with *NextWireWindowOutsideTestError and created neither <root>/wal nor
// <root>/host, and 1 otherwise, naming what went wrong on stderr.
package main

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"

	quicraft "github.com/jeremyhahn/go-quicraft/pkg"
	"github.com/jeremyhahn/go-quicraft/pkg/config"
)

func main() {
	if err := run(os.Args[1:]); err != nil {
		fmt.Fprintln(os.Stderr, "nextwirewindow:", err)
		os.Exit(1)
	}
	fmt.Println("refused")
}

func run(args []string) error {
	if len(args) != 1 {
		return errors.New("usage: nextwirewindow <root>")
	}
	cfg := config.HostConfig{
		WALDir:         filepath.Join(args[0], "wal"),
		NodeHostDir:    filepath.Join(args[0], "host"),
		RaftAddress:    "127.0.0.1:0",
		ListenAddress:  "127.0.0.1:0",
		RTTMillisecond: 5,
		DeploymentID:   1,
	}
	h, err := quicraft.NewHost(cfg, quicraft.WithoutEncryption(), quicraft.WithoutTransport(),
		quicraft.WithNextWireWindow())
	if err == nil {
		_ = h.Close()
		return errors.New("host creation accepted WithNextWireWindow in an ordinary executable")
	}
	var typed *quicraft.NextWireWindowOutsideTestError
	if !errors.Is(err, quicraft.ErrNextWireWindowOutsideTest) || !errors.As(err, &typed) {
		return fmt.Errorf("host creation error = %v (%T), want *NextWireWindowOutsideTestError", err, err)
	}
	for _, dir := range []string{cfg.WALDir, cfg.NodeHostDir} {
		if _, statErr := os.Stat(dir); !errors.Is(statErr, os.ErrNotExist) {
			return fmt.Errorf("refused NewHost touched %s (stat err %v)", dir, statErr)
		}
	}
	return nil
}
