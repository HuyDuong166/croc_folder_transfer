package croc

import (
	"bytes"
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"testing"

	"github.com/schollz/croc/v11/src/receivefs"
	"github.com/schollz/croc/v11/src/utils"
)

func updateTestClient(t *testing.T) *Client {
	t.Helper()
	dir := t.TempDir()
	t.Chdir(dir)
	root, err := receivefs.OpenRoot(dir)
	if err != nil {
		t.Fatal(err)
	}
	c := &Client{Options: Options{SharedSecret: "update-test", HashAlgorithm: "xxhash", Overwrite: true}, receiveRoot: root, stop: newStop(context.Background()), receiveMutex: new(sync.Mutex), FilesHasFinished: make(map[int]struct{})}
	for _, name := range []string{"a", "b"} {
		if err := os.WriteFile(filepath.Join(dir, name), []byte("old-"+name), 0o640); err != nil {
			t.Fatal(err)
		}
		source := filepath.Join(t.TempDir(), name)
		if err := os.WriteFile(source, []byte("new-"+name), 0o640); err != nil {
			t.Fatal(err)
		}
		hash, err := utils.HashFile(source, "xxhash")
		if err != nil {
			t.Fatal(err)
		}
		c.FilesToTransfer = append(c.FilesToTransfer, FileInfo{Name: name, FolderRemote: ".", Size: 5, Mode: 0o640, Hash: hash, Prepared: true})
	}
	c.initResumeCheckpoint("receiver")
	if err := c.initReceiveUpdate(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { c.stop.Cancel(); c.closeReceiveFilesystem() })
	return c
}

func stageUpdateFile(t *testing.T, c *Client, index int, data string) string {
	t.Helper()
	name, err := c.receiveUpdatePath(index)
	if err != nil {
		t.Fatal(err)
	}
	f, err := c.receiveRoot.OpenFile(name, os.O_CREATE|os.O_RDWR|os.O_TRUNC, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.WriteString(data); err != nil {
		t.Fatal(err)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}
	return name
}

func assertUpdateFile(t *testing.T, c *Client, name, want string) {
	t.Helper()
	got, err := os.ReadFile(filepath.Join(c.receiveRoot.Name(), filepath.FromSlash(name)))
	if err != nil || !bytes.Equal(got, []byte(want)) {
		t.Fatalf("%s = %q, %v; want %q", name, got, err, want)
	}
}

func TestReceiveUpdateDefersAllFilesUntilFinish(t *testing.T) {
	c := updateTestClient(t)
	stageUpdateFile(t, c, 0, "new-a")
	assertUpdateFile(t, c, "a", "old-a")
	stageUpdateFile(t, c, 1, "new-b")
	assertUpdateFile(t, c, "b", "old-b")
	dir := c.receiveUpdate.Dir
	if err := c.finishReceiveUpdate(); err != nil {
		t.Fatal(err)
	}
	assertUpdateFile(t, c, "a", "new-a")
	assertUpdateFile(t, c, "b", "new-b")
	if _, err := c.receiveRoot.Lstat(dir); !os.IsNotExist(err) {
		t.Fatalf("transaction remains: %v", err)
	}
}

func TestReceiveUpdateRejectsBadHashBeforePublishingAnyFile(t *testing.T) {
	c := updateTestClient(t)
	stageUpdateFile(t, c, 0, "new-a")
	stageUpdateFile(t, c, 1, "wrong")
	if err := c.finishReceiveUpdate(); err == nil {
		t.Fatal("accepted corrupt stage")
	}
	assertUpdateFile(t, c, "a", "old-a")
	assertUpdateFile(t, c, "b", "old-b")
}

func TestReceiveUpdateRestartKeepsStagedData(t *testing.T) {
	c := updateTestClient(t)
	staged := stageUpdateFile(t, c, 0, "new")
	c.receiveUpdate = nil
	if err := c.initReceiveUpdate(); err != nil {
		t.Fatal(err)
	}
	if got := c.receiveDataPath(0); got != staged {
		t.Fatalf("resume uses %q, want %q", got, staged)
	}
	assertUpdateFile(t, c, "a", "old-a")
	assertUpdateFile(t, c, staged, "new")
}

func TestReceiveUpdateFallbackPreservesPartialDataAndReleasesOld(t *testing.T) {
	c := updateTestClient(t)
	stageUpdateFile(t, c, 0, "new-a")
	staged := stageUpdateFile(t, c, 1, "new")
	f, err := c.receiveRoot.OpenFile(staged, os.O_RDWR, 0)
	if err != nil {
		t.Fatal(err)
	}
	c.CurrentFile, c.FilesToTransferCurrentNum = f, 1
	if err := c.fallbackReceiveUpdate(); err != nil {
		t.Fatal(err)
	}
	if !c.receiveUpdate.Direct {
		t.Fatal("not in direct mode")
	}
	assertUpdateFile(t, c, "a", "new-a")
	if _, err := c.CurrentFile.WriteAt([]byte("-b"), 3); err != nil {
		t.Fatal(err)
	}
	if err := c.CurrentFile.Close(); err != nil {
		t.Fatal(err)
	}
	c.CurrentFile = nil
	assertUpdateFile(t, c, "b", "new-b")
	c.receiveUpdate = nil
	if err := c.initReceiveUpdate(); err != nil {
		t.Fatal(err)
	}
	if !c.receiveUpdate.Direct {
		t.Fatal("lost persisted direct mode")
	}
}

func TestReceiveUpdateLowSpaceChoosesDirectPath(t *testing.T) {
	c := updateTestClient(t)
	previous := receiveAvailableBytes
	receiveAvailableBytes = func(*receivefs.Root) (uint64, error) { return 0, nil }
	t.Cleanup(func() { receiveAvailableBytes = previous })
	name, err := c.receiveUpdatePath(0)
	if err != nil {
		t.Fatal(err)
	}
	if name != "a" || !c.receiveUpdate.Direct {
		t.Fatalf("path=%q, direct=%v", name, c.receiveUpdate.Direct)
	}
}

func TestReceiveUpdateRegularInitializerWritesStage(t *testing.T) {
	c := updateTestClient(t)
	c.FilesToTransferCurrentNum = 0
	if err := c.recipientInitializeFile(); err != nil {
		t.Fatal(err)
	}
	if _, err := c.CurrentFile.WriteAt([]byte("new-a"), 0); err != nil {
		t.Fatal(err)
	}
	if err := c.CurrentFile.Close(); err != nil {
		t.Fatal(err)
	}
	c.CurrentFile = nil
	assertUpdateFile(t, c, "a", "old-a")
	assertUpdateFile(t, c, c.receiveDataPath(0), "new-a")
}

func TestReceiveUpdateEmptyFileDoesNotTruncateOldEarly(t *testing.T) {
	c := updateTestClient(t)
	c.FilesToTransfer[0].Size = 0
	c.FilesToTransfer[0].Hash = nil
	if err := c.createEmptyFileAndFinish(c.FilesToTransfer[0], 0); err != nil {
		t.Fatal(err)
	}
	assertUpdateFile(t, c, "a", "old-a")
	if err := c.finishReceiveUpdate(); err != nil {
		t.Fatal(err)
	}
	assertUpdateFile(t, c, "a", "")
}

func TestReceiveUpdateRecoversInterruptedPublication(t *testing.T) {
	c := updateTestClient(t)
	staged := stageUpdateFile(t, c, 0, "new-a")
	u := c.receiveUpdate
	u.Publishing = true
	u.Entries["a"].Moving, u.Entries["a"].HadOld = true, true
	if err := u.save(c.receiveRoot); err != nil {
		t.Fatal(err)
	}
	if err := c.receiveRoot.Rename("a", u.backup("a")); err != nil {
		t.Fatal(err)
	}
	if err := c.receiveRoot.Rename(staged, "a"); err != nil {
		t.Fatal(err)
	}
	c.receiveUpdate = nil
	if err := c.initReceiveUpdate(); err != nil {
		t.Fatal(err)
	}
	assertUpdateFile(t, c, "a", "old-a")
	assertUpdateFile(t, c, staged, "new-a")
	if err := c.finishReceiveUpdate(); err != nil {
		t.Fatal(err)
	}
	assertUpdateFile(t, c, "a", "new-a")
}

func TestReceiveUpdateRollsBackEarlierFilesOnPublicationFailure(t *testing.T) {
	c := updateTestClient(t)
	stageUpdateFile(t, c, 0, "new-a")
	stageUpdateFile(t, c, 1, "new-b")
	if err := c.receiveRoot.Remove("b"); err != nil {
		t.Fatal(err)
	}
	if err := c.receiveRoot.MkdirAll("b", 0o755); err != nil {
		t.Fatal(err)
	}
	if err := c.finishReceiveUpdate(); err == nil {
		t.Fatal("replaced directory")
	}
	assertUpdateFile(t, c, "a", "old-a")
	assertUpdateFile(t, c, c.receiveDataPath(0), "new-a")
}

func TestReceiveUpdateBundleMembersRemainPrivateUntilFinish(t *testing.T) {
	c := bundleTestClient(t)
	prepareTestBundle(t, c)
	c.Options.IsSender = false
	c.FilesHasFinished = make(map[int]struct{})
	root, err := receivefs.OpenRoot(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	c.receiveRoot = root
	c.initResumeCheckpoint("receiver")
	if err := c.initReceiveUpdate(); err != nil {
		t.Fatal(err)
	}
	if err := c.verifyAndCommitBundle(c.bundleState().spool); err != nil {
		t.Fatal(err)
	}
	for i, info := range c.FilesToTransfer {
		if _, err := root.Lstat(info.Name); !os.IsNotExist(err) {
			t.Fatalf("bundle published %s early: %v", info.Name, err)
		}
		if c.receiveDataPath(i) == info.Name {
			t.Fatal("bundle not staged")
		}
	}
	if err := c.finishReceiveUpdate(); err != nil {
		t.Fatal(err)
	}
	for _, info := range c.FilesToTransfer {
		got, err := os.ReadFile(filepath.Join(root.Name(), info.Name))
		want, _ := os.ReadFile(sourceFilePath(info))
		if err != nil || !bytes.Equal(got, want) {
			t.Fatalf("bundle member %s: %v", info.Name, err)
		}
	}
}

func TestReceiveUpdateCommittedJournalNeverRestoresOldContent(t *testing.T) {
	c := updateTestClient(t)
	staged := stageUpdateFile(t, c, 0, "new-a")
	u := c.receiveUpdate
	u.Publishing, u.Committed = false, true
	u.Entries["a"].Moving, u.Entries["a"].HadOld = true, true
	if err := c.receiveRoot.Rename("a", u.backup("a")); err != nil {
		t.Fatal(err)
	}
	if err := c.receiveRoot.Rename(staged, "a"); err != nil {
		t.Fatal(err)
	}
	if err := u.save(c.receiveRoot); err != nil {
		t.Fatal(err)
	}
	c.receiveUpdate = nil
	if err := c.initReceiveUpdate(); err != nil {
		t.Fatal(err)
	}
	assertUpdateFile(t, c, "a", "new-a")
}

func TestReceiveUpdateDiskFullDuringChunkWriteRetriesDirectly(t *testing.T) {
	c := updateTestClient(t)
	name := stageUpdateFile(t, c, 0, "ne")
	f, err := c.receiveRoot.OpenFile(name, os.O_RDWR, 0)
	if err != nil {
		t.Fatal(err)
	}
	c.CurrentFile = f
	previous := receiveChunkWriteAt
	calls := 0
	receiveChunkWriteAt = func(f *os.File, data []byte, offset int64) (int, error) {
		calls++
		if calls == 1 {
			return 0, &os.PathError{Op: "write", Path: f.Name(), Err: syscall.ENOSPC}
		}
		return f.WriteAt(data, offset)
	}
	t.Cleanup(func() { receiveChunkWriteAt = previous })
	written, err := c.writeReceiveUpdateChunk([]byte("w-a"), 2)
	if err != nil {
		t.Fatal(err)
	}
	if err := written.Close(); err != nil {
		t.Fatal(err)
	}
	c.CurrentFile = nil
	if calls != 2 || !c.receiveUpdate.Direct {
		t.Fatalf("calls=%d direct=%v", calls, c.receiveUpdate.Direct)
	}
	assertUpdateFile(t, c, "a", "new-a")
}

func TestReceiveUpdateOtherWriteErrorsDoNotDestroyOldFile(t *testing.T) {
	c := updateTestClient(t)
	name := stageUpdateFile(t, c, 0, "ne")
	f, err := c.receiveRoot.OpenFile(name, os.O_RDWR, 0)
	if err != nil {
		t.Fatal(err)
	}
	c.CurrentFile = f
	defer f.Close()
	previous := receiveChunkWriteAt
	receiveChunkWriteAt = func(*os.File, []byte, int64) (int, error) { return 0, os.ErrPermission }
	t.Cleanup(func() { receiveChunkWriteAt = previous })
	if _, err := c.writeReceiveUpdateChunk([]byte("w-a"), 2); !errors.Is(err, os.ErrPermission) {
		t.Fatalf("error=%v", err)
	}
	if c.receiveUpdate.Direct {
		t.Fatal("permission error triggered destructive fallback")
	}
	assertUpdateFile(t, c, "a", "old-a")
}

func TestReceiveUpdateRejectsReusedCodeWithDifferentManifest(t *testing.T) {
	c := updateTestClient(t)
	stageUpdateFile(t, c, 0, "new-a")
	c.FilesToTransfer = c.FilesToTransfer[1:]
	c.receiveUpdate = nil
	if err := c.initReceiveUpdate(); err == nil {
		t.Fatal("accepted stale transaction for removed file")
	}
	assertUpdateFile(t, c, "a", "old-a")
}

func TestReceiveUpdateResumesRenamedDestination(t *testing.T) {
	c := updateTestClient(t)
	c.Options.Rename = true
	decision, err := c.preflightReceiveFile(0)
	if err != nil || !decision.requested {
		t.Fatalf("preflight: %+v %v", decision, err)
	}
	renamed := c.FilesToTransfer[0].Name
	if renamed == "a" {
		t.Fatal("file was not renamed")
	}
	staged := stageUpdateFile(t, c, 0, "new")
	c.FilesToTransfer[0].Name = "a"
	c.receiveUpdate = nil
	if err := c.initReceiveUpdate(); err != nil {
		t.Fatal(err)
	}
	if c.FilesToTransfer[0].Name != renamed {
		t.Fatal("lost rename mapping")
	}
	if _, err := c.preflightReceiveFile(0); err != nil {
		t.Fatal(err)
	}
	if c.FilesToTransfer[0].Name != renamed {
		t.Fatal("renamed staged file a second time")
	}
	assertUpdateFile(t, c, staged, "new")
	assertUpdateFile(t, c, "a", "old-a")
}

func TestReceiveUpdateAllowsOrdinaryCrocPrefixedFilenameOnResume(t *testing.T) {
	c := updateTestClient(t)
	c.FilesToTransfer[0].Name = ".croc-config"
	staged := stageUpdateFile(t, c, 0, "new")
	c.receiveUpdate = nil
	if err := c.initReceiveUpdate(); err != nil {
		t.Fatal(err)
	}
	assertUpdateFile(t, c, staged, "new")
}

func TestReceiveUpdateStorageNamespaceIsRejectedInMetadata(t *testing.T) {
	for _, folder := range []string{".croc-update-test", "project/.CROC-UPDATE-test"} {
		if _, _, err := normalizeReceiveFilePath(folder, "payload"); err == nil {
			t.Fatalf("accepted internal storage folder %s", folder)
		}
	}
	if _, _, err := normalizeReceiveFilePath("project", ".croc-update-test"); err == nil {
		t.Fatal("accepted internal storage filename")
	}
}

func TestReceiveUpdatePublicationJournalDiskFullFallsBack(t *testing.T) {
	c := updateTestClient(t)
	stageUpdateFile(t, c, 0, "new-a")
	u := c.receiveUpdate
	previous := receiveUpdateWriteJournal
	calls := 0
	receiveUpdateWriteJournal = func(root *receivefs.Root, name string, data []byte) error {
		calls++
		if calls == 1 {
			return syscall.ENOSPC
		}
		return previous(root, name, data)
	}
	t.Cleanup(func() { receiveUpdateWriteJournal = previous })
	if err := c.finishReceiveUpdate(); err != nil {
		t.Fatal(err)
	}
	if !u.Direct {
		t.Fatal("journal ENOSPC did not switch modes")
	}
	assertUpdateFile(t, c, "a", "new-a")
}

func TestReceiveUpdateBundleSpoolSharesDestinationFilesystem(t *testing.T) {
	c := updateTestClient(t)
	t.Setenv("TMPDIR", t.TempDir())
	f, err := c.createReceiveBundleSpool()
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	name, err := filepath.Rel(c.receiveRoot.Name(), f.Name())
	if err != nil || strings.HasPrefix(name, "..") {
		t.Fatalf("spool is outside receiver root: %s, %v", f.Name(), err)
	}
}

func TestReceiveUpdateFallbackDoesNotRemoveConflictingDirectory(t *testing.T) {
	c := updateTestClient(t)
	stageUpdateFile(t, c, 0, "new")
	if err := c.receiveRoot.Remove("a"); err != nil {
		t.Fatal(err)
	}
	if err := c.receiveRoot.MkdirAll("a", 0o755); err != nil {
		t.Fatal(err)
	}
	if err := c.fallbackReceiveUpdate(); err == nil {
		t.Fatal("removed conflicting directory during fallback")
	}
	stat, err := c.receiveRoot.Lstat("a")
	if err != nil || !stat.IsDir() {
		t.Fatalf("directory lost: %v", err)
	}
}
