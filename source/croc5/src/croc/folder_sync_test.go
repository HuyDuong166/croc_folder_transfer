package croc

import (
	"bytes"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"
)

func TestFolderSyncOneWayDiffAndTrash(t *testing.T) {
	sourceParent := t.TempDir()
	destDir := t.TempDir()
	tempDir := t.TempDir()
	t.Setenv("TMPDIR", tempDir)
	t.Setenv("TMP", tempDir)
	t.Setenv("TEMP", tempDir)
	t.Chdir(destDir)

	folderRoot := filepath.Join(sourceParent, "sync_payload")
	if err := os.MkdirAll(folderRoot, 0o755); err != nil {
		t.Fatalf("mkdir sender root: %v", err)
	}

	// Sender files:
	// (a) unchanged.txt (same content as receiver, different ModTime to verify hash check)
	// (b) added.txt (new on sender)
	// (c) modified.txt (updated content on sender)
	unchangedContent := []byte("unchanged file content for croc sync\n")
	addedContent := []byte("brand new file added on sender\n")
	modifiedOldContent := []byte("old version on receiver\n")
	modifiedNewContent := []byte("new updated version from sender\n")
	dupAContent := []byte("duplicate name in folder a\n")
	dupBContent := []byte("duplicate name in folder b\n")

	senderMod := time.Date(2025, 3, 1, 10, 0, 0, 0, time.UTC)
	receiverModShifted := senderMod.Add(3 * time.Hour)

	if err := os.WriteFile(filepath.Join(folderRoot, "unchanged.txt"), unchangedContent, 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.Chtimes(filepath.Join(folderRoot, "unchanged.txt"), senderMod, senderMod); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(folderRoot, "added.txt"), addedContent, 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(folderRoot, "modified.txt"), modifiedNewContent, 0o644); err != nil {
		t.Fatal(err)
	}

	// Pre-populate receiver directory with:
	// - unchanged.txt (shifted ModTime)
	// - modified.txt (old content)
	// - a/dup.txt & b/dup.txt (deleted on sender -> must move to .croc-trash preserving subdirs)
	// - unrelated.txt outside sync_payload (must remain untouched)
	recvRoot := filepath.Join(destDir, "sync_payload")
	for _, dir := range []string{filepath.Join(recvRoot, "a"), filepath.Join(recvRoot, "b")} {
		if err := os.MkdirAll(dir, 0o755); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.WriteFile(filepath.Join(recvRoot, "unchanged.txt"), unchangedContent, 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.Chtimes(filepath.Join(recvRoot, "unchanged.txt"), receiverModShifted, receiverModShifted); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(recvRoot, "modified.txt"), modifiedOldContent, 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(recvRoot, "a", "dup.txt"), dupAContent, 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(recvRoot, "b", "dup.txt"), dupBContent, 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(destDir, "unrelated.txt"), []byte("keep me"), 0o644); err != nil {
		t.Fatal(err)
	}

	port, stopRelay := startReconnectRelay(t)
	defer stopRelay()

	baseOpts := Options{
		SharedSecret:     fmt.Sprintf("folder-sync-%d", time.Now().UnixNano()),
		RelayAddress:     "127.0.0.1:" + port,
		RelayPassword:    "pass123",
		NoPrompt:         true,
		DisableLocal:     true,
		DisableClipboard: true,
		Curve:            "siec",
	}
	sendOpts := baseOpts
	sendOpts.IsSender = true
	sendOpts.Sync = true
	sendOpts.Transport = TransportRelay

	sender, err := newTestClient(sendOpts)
	if err != nil {
		t.Fatalf("new sender: %v", err)
	}
	receiver, err := newTestClient(baseOpts)
	if err != nil {
		t.Fatalf("new receiver: %v", err)
	}

	files, emptyFolders, totalFolders, err := GetFilesInfo([]string{folderRoot}, false, false, nil)
	if err != nil {
		t.Fatalf("GetFilesInfo: %v", err)
	}

	errs := make(chan error, 2)
	go func() { errs <- sender.Send(files, emptyFolders, totalFolders) }()
	go func() {
		if err := waitHashed(sender); err != nil {
			errs <- err
			return
		}
		errs <- receiver.Receive()
	}()
	waitForTransferResults(t, errs, 2, 60*time.Second, sender, receiver)

	// (a) Unchanged file was skipped without re-transfer.
	if receiver.numberOfUnchangedFiles != 1 {
		t.Fatalf("numberOfUnchangedFiles = %d, want 1", receiver.numberOfUnchangedFiles)
	}
	if receiver.numberOfTransferredFiles != 2 {
		t.Fatalf("numberOfTransferredFiles = %d, want 2 (added + modified)", receiver.numberOfTransferredFiles)
	}
	gotUnchanged, err := os.ReadFile(filepath.Join(recvRoot, "unchanged.txt"))
	if err != nil || !bytes.Equal(gotUnchanged, unchangedContent) {
		t.Fatalf("unchanged.txt mismatch: %v", err)
	}

	// (b) Added file was transferred.
	gotAdded, err := os.ReadFile(filepath.Join(recvRoot, "added.txt"))
	if err != nil || !bytes.Equal(gotAdded, addedContent) {
		t.Fatalf("added.txt mismatch: %v", err)
	}

	// (c) Modified file was overwritten with new content.
	gotModified, err := os.ReadFile(filepath.Join(recvRoot, "modified.txt"))
	if err != nil || !bytes.Equal(gotModified, modifiedNewContent) {
		t.Fatalf("modified.txt mismatch: got %q, want %q (err=%v)", gotModified, modifiedNewContent, err)
	}

	// (d) Both deleted files with identical basenames were moved to .croc-trash/<ts>/... preserving subdirs.
	for _, rel := range []string{filepath.Join("a", "dup.txt"), filepath.Join("b", "dup.txt")} {
		if _, err := os.Stat(filepath.Join(recvRoot, rel)); !os.IsNotExist(err) {
			t.Fatalf("expected %s to be removed from sync root, stat err=%v", rel, err)
		}
	}

	trashEntries, err := os.ReadDir(filepath.Join(destDir, ".croc-trash"))
	if err != nil || len(trashEntries) != 1 || !trashEntries[0].IsDir() {
		t.Fatalf("expected single timestamped trash dir, got %v (err=%v)", trashEntries, err)
	}
	trashRoot := filepath.Join(destDir, ".croc-trash", trashEntries[0].Name(), "sync_payload")
	gotTrashA, err := os.ReadFile(filepath.Join(trashRoot, "a", "dup.txt"))
	if err != nil || !bytes.Equal(gotTrashA, dupAContent) {
		t.Fatalf("trash a/dup.txt mismatch: got %q (err=%v)", gotTrashA, err)
	}
	gotTrashB, err := os.ReadFile(filepath.Join(trashRoot, "b", "dup.txt"))
	if err != nil || !bytes.Equal(gotTrashB, dupBContent) {
		t.Fatalf("trash b/dup.txt mismatch: got %q (err=%v)", gotTrashB, err)
	}

	// Unrelated file outside sync_payload must remain untouched.
	gotUnrelated, err := os.ReadFile(filepath.Join(destDir, "unrelated.txt"))
	if err != nil || string(gotUnrelated) != "keep me" {
		t.Fatalf("unrelated.txt modified: %q (err=%v)", gotUnrelated, err)
	}
}


func TestBuildSyncSummaryClassification(t *testing.T) {
	destDir := t.TempDir()
	t.Chdir(destDir)

	if err := os.MkdirAll(filepath.Join(destDir, "proj", "sub"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Join(destDir, "proj", "extra-dir"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(destDir, "proj", "same.txt"), []byte("same"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(destDir, "proj", "update.txt"), []byte("old"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(destDir, "proj", "extra.txt"), []byte("extra"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(destDir, "proj", ".croc-resume-123"), []byte("resume"), 0o600); err != nil {
		t.Fatal(err)
	}

	c, err := newTestClient(Options{
		IsSender:     false,
		SharedSecret: "sync-summary-test",
		Curve:        "siec",
		Sync:         true,
		NoPrompt:     true,
	})
	if err != nil {
		t.Fatal(err)
	}

	defer c.closeReceiveFilesystem()

	c.syncRoots = []string{"proj"}
	c.FilesToTransfer = []FileInfo{
		{Name: "same.txt", FolderRemote: "proj", Size: 4},
		{Name: "update.txt", FolderRemote: "proj", Size: 10},
		{Name: "new.txt", FolderRemote: "proj/sub", Size: 5},
	}
	c.EmptyFoldersToTransfer = []FileInfo{
		{FolderRemote: "proj/new-empty"},
	}

	summary, err := c.buildSyncSummary()
	if err != nil {
		t.Fatalf("buildSyncSummary() error = %v", err)
	}
	if !reflect.DeepEqual(summary.Added, []string{"proj/new-empty/", "proj/sub/new.txt"}) {
		t.Fatalf("Added = %v, want [proj/new-empty/ proj/sub/new.txt]", summary.Added)
	}
	if !reflect.DeepEqual(summary.Updated, []string{"proj/update.txt"}) {
		t.Fatalf("Updated = %v, want [proj/update.txt]", summary.Updated)
	}
	if !reflect.DeepEqual(summary.Deleted, []string{"proj/extra-dir/", "proj/extra.txt"}) {
		t.Fatalf("Deleted = %v, want [proj/extra-dir/ proj/extra.txt]", summary.Deleted)
	}

	formatted := formatSyncSummary(summary)
	for _, want := range []string{
		"[+ Thêm mới] proj/sub/new.txt",
		"[~ Cập nhật] proj/update.txt",
		"[- Xóa bỏ]   proj/extra.txt",
		"Sync summary: 2 added, 1 updated, 2 deleted",
	} {
		if !strings.Contains(formatted, want) {
			t.Fatalf("formatted summary missing %q:\n%s", want, formatted)
		}
	}
}

func TestPrintSyncSummarySkippedOnReconnect(t *testing.T) {
	destDir := t.TempDir()
	t.Chdir(destDir)

	c, err := newTestClient(Options{
		IsSender:     false,
		SharedSecret: "sync-summary-test",
		Curve:        "siec",
		Sync:         true,
		NoPrompt:     true,
		Overwrite:    true,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer c.closeReceiveFilesystem()

	c.syncRoots = []string{"proj"}
	c.FilesToTransfer = []FileInfo{{Name: "a.txt", FolderRemote: "proj", Size: 1}}

	var firstBuf bytes.Buffer
	c.printSyncSummary(&firstBuf)
	if !strings.Contains(firstBuf.String(), "Sync summary: 1 added, 0 updated, 0 deleted") {
		t.Fatalf("expected summary on initial attempt even with NoPrompt/Overwrite, got %q", firstBuf.String())
	}

	c.reconnecting.Store(true)
	var reconnectBuf bytes.Buffer
	c.printSyncSummary(&reconnectBuf)
	if reconnectBuf.Len() != 0 {
		t.Fatalf("expected no summary on reconnect, got %q", reconnectBuf.String())
	}

	c.reconnecting.Store(false)
	c.userAcceptedTransfer.Store(true)
	var acceptedBuf bytes.Buffer
	c.printSyncSummary(&acceptedBuf)
	if acceptedBuf.Len() != 0 {
		t.Fatalf("expected no summary when userAcceptedTransfer=true, got %q", acceptedBuf.String())
	}
}
