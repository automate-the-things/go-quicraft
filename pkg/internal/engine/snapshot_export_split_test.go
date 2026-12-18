package engine

import (
	"os"
	"path/filepath"
	"testing"
)

// TestStashPreviousExport_CrashBetweenRenamesSplitsThePair pins the crash
// window docs/threat-model.md T3 tells operators about (#1670): the previous
// export's snapshot.meta is moved into the backup directory before its
// snapshot.dat, so a process that dies between the two renames leaves the
// previous metadata in the backup and its data still in the export directory.
// Saving only the backup directory would keep half of the pair.
func TestStashPreviousExport_CrashBetweenRenamesSplitsThePair(t *testing.T) {
	exportPath := filepath.Join(t.TempDir(), "export")
	if err := os.MkdirAll(exportPath, 0o750); err != nil {
		t.Fatalf("mkdir export: %v", err)
	}
	for _, name := range []string{snapshotDataFile, snapshotMetadataFile} {
		if err := os.WriteFile(filepath.Join(exportPath, name), []byte("previous "+name), 0o600); err != nil {
			t.Fatalf("write previous %s: %v", name, err)
		}
	}

	var order []string
	checkedWindow := false
	withExportRename(t, func(oldpath, newpath string) error {
		order = append(order, filepath.Base(oldpath))
		if len(order) == 2 {
			// The state a crash here would leave on disk.
			backup := filepath.Dir(newpath)
			if _, err := os.Stat(filepath.Join(backup, snapshotMetadataFile)); err != nil {
				t.Errorf("previous metadata not in the backup before the data rename: %v", err)
			}
			if _, err := os.Stat(filepath.Join(exportPath, snapshotDataFile)); err != nil {
				t.Errorf("previous data not in the export directory before its rename: %v", err)
			}
			if _, err := os.Stat(filepath.Join(exportPath, snapshotMetadataFile)); !os.IsNotExist(err) {
				t.Errorf("previous metadata still in the export directory: %v", err)
			}
			checkedWindow = true
		}
		return os.Rename(oldpath, newpath)
	})

	b, err := stashPreviousExport(exportPath)
	if err != nil {
		t.Fatalf("stashPreviousExport: %v", err)
	}
	if want := []string{snapshotMetadataFile, snapshotDataFile}; len(order) != 2 || order[0] != want[0] || order[1] != want[1] {
		t.Fatalf("rename order = %v, want %v", order, want)
	}
	if !checkedWindow {
		t.Fatal("the window between the two renames was not observed")
	}
	if b.dir == "" {
		t.Fatal("no backup directory was created")
	}
}
