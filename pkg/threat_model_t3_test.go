package quicraft

import (
	"bytes"
	"context"
	"io/fs"
	"os"
	"path/filepath"
	"testing"
	"time"
)

// t3Posture is one at-rest posture of docs/threat-model.md T3 and what that
// threat model says the write-ahead log and the stored snapshot hold under it.
type t3Posture struct {
	name string
	opt  func(t *testing.T) HostOption
	// encryptsAtRest is true when the write-ahead log records and the stored
	// snapshot are encrypted under this posture.
	encryptsAtRest bool
}

// t3Run starts one shard under the posture on the default write-ahead log,
// proposes a command carrying cmdMarker, takes a snapshot whose data is payload
// with an ExportPath export, and returns the bytes of every write-ahead log
// file, the stored snapshot, the ExportPath export and an ExportSnapshot
// stream.
func t3Run(t *testing.T, p t3Posture, cmdMarker, payload []byte) (wal, stored, exportPath, exportStream []byte) {
	t.Helper()
	cfg := testHostConfig(t)
	h, err := NewHost(cfg, WithoutTransport(), p.opt(t))
	if err != nil {
		t.Fatalf("NewHost: %v", err)
	}
	defer func() { _ = h.Close() }()

	create := func(uint64, uint64) interface{} { return &payloadSnapshotSM{payload: payload} }
	if startErr := h.StartShard(map[uint64]string{1: "127.0.0.1:5000"}, false, create,
		testShardConfig(1, 1)); startErr != nil {
		t.Fatalf("StartShard: %v", startErr)
	}
	waitForLeader(t, h, 1)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	if _, proposeErr := h.SyncPropose(ctx, 1, cmdMarker); proposeErr != nil {
		t.Fatalf("SyncPropose: %v", proposeErr)
	}
	exportDir := t.TempDir()
	if _, snapErr := h.SyncRequestSnapshot(ctx, 1, SnapshotOption{ExportPath: exportDir}); snapErr != nil {
		t.Fatalf("SyncRequestSnapshot with ExportPath: %v", snapErr)
	}

	ss, getErr := h.logdb.GetSnapshot(1, 1)
	if getErr != nil {
		t.Fatalf("GetSnapshot: %v", getErr)
	}
	if stored, err = os.ReadFile(filepath.Join(ss.Filepath, "snapshot.dat")); err != nil {
		t.Fatalf("read the stored snapshot: %v", err)
	}
	if exportPath, err = os.ReadFile(filepath.Join(exportDir, "snapshot.dat")); err != nil {
		t.Fatalf("read the ExportPath export: %v", err)
	}
	var buf bytes.Buffer
	if expErr := h.ExportSnapshot(ctx, 1, &buf); expErr != nil {
		t.Fatalf("ExportSnapshot: %v", expErr)
	}
	exportStream = buf.Bytes()

	walkErr := filepath.WalkDir(cfg.WALDir, func(path string, d fs.DirEntry, werr error) error {
		if werr != nil {
			return werr
		}
		if d.Type().IsRegular() {
			data, readErr := os.ReadFile(path)
			if readErr != nil {
				return readErr
			}
			wal = append(wal, data...)
		}
		return nil
	})
	if walkErr != nil {
		t.Fatalf("read the write-ahead log directory: %v", walkErr)
	}
	if len(wal) == 0 {
		t.Fatal("the write-ahead log directory holds no data: the check would be vacuous")
	}
	return wal, stored, exportPath, exportStream
}

// TestThreatModelT3_EncryptionOnlyWhenConfiguredExportsAlwaysPlaintext checks
// docs/threat-model.md T3 against the code (#1605): data is encrypted at rest
// only when an encrypting barrier is configured. Under WithoutEncryption the
// write-ahead log records and the stored snapshot are plaintext. Under either
// posture, both export paths (ExportSnapshot and SnapshotOption.ExportPath)
// write plaintext snapshot data.
func TestThreatModelT3_EncryptionOnlyWhenConfiguredExportsAlwaysPlaintext(t *testing.T) {
	postures := []t3Posture{
		{
			name: "WithoutEncryption",
			opt:  func(*testing.T) HostOption { return WithoutEncryption() },
		},
		{
			name:           "EncryptingWithBarrier",
			opt:            func(t *testing.T) HostOption { return WithBarrier(createTestBarrier(t)) },
			encryptsAtRest: true,
		},
	}
	for _, p := range postures {
		t.Run(p.name, func(t *testing.T) {
			cmdMarker := []byte("T3-WAL-COMMAND-MARKER-7c41e9b2")
			payload := bytes.Repeat([]byte("T3-SNAPSHOT-PAYLOAD-d05a"), 64)
			wal, stored, exportPath, exportStream := t3Run(t, p, cmdMarker, payload)

			if got := bytes.Contains(wal, cmdMarker); got == p.encryptsAtRest {
				t.Errorf("write-ahead log holds the command in cleartext = %v, want %v", got, !p.encryptsAtRest)
			}
			if got := bytes.Contains(stored, payload[:64]); got == p.encryptsAtRest {
				t.Errorf("stored snapshot holds the payload in cleartext = %v, want %v", got, !p.encryptsAtRest)
			}
			if !bytes.Contains(exportPath, payload) {
				t.Error("the ExportPath export does not hold the snapshot data in plaintext")
			}
			if !bytes.Contains(exportStream, payload) {
				t.Error("the ExportSnapshot stream does not hold the snapshot data in plaintext")
			}
		})
	}
}
