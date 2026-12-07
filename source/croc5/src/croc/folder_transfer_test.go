package croc

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"runtime"
	"testing"
	"time"
)

func sha256File(t *testing.T, path string) [32]byte {
	t.Helper()
	f, err := os.Open(path)
	if err != nil {
		t.Fatalf("open %s for sha256: %v", path, err)
	}
	defer f.Close()
	h := sha256.New()
	if _, err := io.Copy(h, f); err != nil {
		t.Fatalf("hash %s: %v", path, err)
	}
	var sum [32]byte
	copy(sum[:], h.Sum(nil))
	return sum
}

func TestFolderTransferPreservesTreeMetadataAndLargeFile(t *testing.T) {
	sourceParent := t.TempDir()
	destDir := t.TempDir()
	tempDir := t.TempDir()
	t.Setenv("TMPDIR", tempDir)
	t.Setenv("TMP", tempDir)
	t.Setenv("TEMP", tempDir)
	t.Chdir(destDir)

	folderRoot := filepath.Join(sourceParent, "tree_payload")
	emptyTop := filepath.Join(folderRoot, "empty_top")
	emptyNested := filepath.Join(folderRoot, "level1", "empty_nested")
	level2Dir := filepath.Join(folderRoot, "level1", "level2")
	for _, dir := range []string{emptyTop, emptyNested, level2Dir} {
		if err := os.MkdirAll(dir, 0o755); err != nil {
			t.Fatalf("mkdir %s: %v", dir, err)
		}
	}

	modTimeOld := time.Date(2024, 5, 10, 12, 30, 0, 0, time.UTC)
	zeroPath := filepath.Join(folderRoot, "level1", "zero.txt")
	if err := os.WriteFile(zeroPath, nil, 0o644); err != nil {
		t.Fatalf("write zero.txt: %v", err)
	}
	if err := os.Chtimes(zeroPath, modTimeOld, modTimeOld); err != nil {
		t.Fatalf("chtimes zero.txt: %v", err)
	}

	smallPath := filepath.Join(level2Dir, "small.txt")
	smallData := []byte("hello croc folder tree transfer\n")
	if err := os.WriteFile(smallPath, smallData, 0o640); err != nil {
		t.Fatalf("write small.txt: %v", err)
	}
	if err := os.Chtimes(smallPath, modTimeOld, modTimeOld); err != nil {
		t.Fatalf("chtimes small.txt: %v", err)
	}

	// Create a >50MB file with deterministic non-trivial pattern so it exercises
	// multi-chunk transfer, encryption, and hash verification.
	const largeSize = 52 * 1024 * 1024
	largePath := filepath.Join(level2Dir, "large.bin")
	largeFile, err := os.OpenFile(largePath, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o644)
	if err != nil {
		t.Fatalf("create large.bin: %v", err)
	}
	buf := make([]byte, 1024*1024)
	for mb := 0; mb < 52; mb++ {
		for off := 0; off < len(buf); off += 8 {
			binary.LittleEndian.PutUint64(buf[off:], uint64(mb*len(buf)+off)*0x9e3779b97f4a7c15)
		}
		if _, err := largeFile.Write(buf); err != nil {
			largeFile.Close()
			t.Fatalf("write large.bin: %v", err)
		}
	}
	if err := largeFile.Close(); err != nil {
		t.Fatalf("close large.bin: %v", err)
	}
	if err := os.Chtimes(largePath, modTimeOld, modTimeOld); err != nil {
		t.Fatalf("chtimes large.bin: %v", err)
	}
	for _, dir := range []string{emptyTop, emptyNested} {
		if err := os.Chtimes(dir, modTimeOld, modTimeOld); err != nil {
			t.Fatalf("chtimes %s: %v", dir, err)
		}
	}

	wantSmallHash := sha256File(t, smallPath)
	wantLargeHash := sha256File(t, largePath)

	port, stopRelay := startReconnectRelay(t)
	defer stopRelay()

	baseOpts := Options{
		SharedSecret:     fmt.Sprintf("folder-tree-%d", time.Now().UnixNano()),
		RelayAddress:     "127.0.0.1:" + port,
		RelayPassword:    "pass123",
		NoPrompt:         true,
		DisableLocal:     true,
		DisableClipboard: true,
		Curve:            "siec",
		Overwrite:        true,
		NoBundle:         true,
	}
	sendOpts := baseOpts
	sendOpts.IsSender = true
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
	if len(files) != 3 {
		t.Fatalf("expected 3 files, got %d", len(files))
	}
	if len(emptyFolders) != 2 {
		t.Fatalf("expected 2 empty folders, got %d", len(emptyFolders))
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

	recvRoot := filepath.Join(destDir, "tree_payload")
	for _, relDir := range []string{"empty_top", filepath.Join("level1", "empty_nested")} {
		info, err := os.Stat(filepath.Join(recvRoot, relDir))
		if err != nil {
			t.Fatalf("missing empty folder %s: %v", relDir, err)
		}
		if !info.IsDir() {
			t.Fatalf("%s is not a directory", relDir)
		}
		if info.ModTime().Sub(modTimeOld).Abs() > 2*time.Second {
			t.Fatalf("empty folder %s modtime = %v, want %v", relDir, info.ModTime(), modTimeOld)
		}
	}

	recvZero := filepath.Join(recvRoot, "level1", "zero.txt")
	zeroInfo, err := os.Stat(recvZero)
	if err != nil {
		t.Fatalf("stat zero.txt: %v", err)
	}
	if zeroInfo.Size() != 0 {
		t.Fatalf("zero.txt size = %d, want 0", zeroInfo.Size())
	}
	if zeroInfo.ModTime().Sub(modTimeOld).Abs() > 2*time.Second {
		t.Fatalf("zero.txt modtime = %v, want %v", zeroInfo.ModTime(), modTimeOld)
	}

	recvSmall := filepath.Join(recvRoot, "level1", "level2", "small.txt")
	if got := sha256File(t, recvSmall); !bytes.Equal(got[:], wantSmallHash[:]) {
		t.Fatalf("small.txt sha256 mismatch")
	}
	smallInfo, err := os.Stat(recvSmall)
	if err != nil {
		t.Fatalf("stat small.txt: %v", err)
	}
	if smallInfo.ModTime().Sub(modTimeOld).Abs() > 2*time.Second {
		t.Fatalf("small.txt modtime = %v, want %v", smallInfo.ModTime(), modTimeOld)
	}
	if runtime.GOOS != "windows" && smallInfo.Mode().Perm() != 0o640 {
		t.Fatalf("small.txt mode = %o, want 0640", smallInfo.Mode().Perm())
	}

	recvLarge := filepath.Join(recvRoot, "level1", "level2", "large.bin")
	largeInfo, err := os.Stat(recvLarge)
	if err != nil {
		t.Fatalf("stat large.bin: %v", err)
	}
	if largeInfo.Size() != largeSize {
		t.Fatalf("large.bin size = %d, want %d", largeInfo.Size(), largeSize)
	}
	if got := sha256File(t, recvLarge); !bytes.Equal(got[:], wantLargeHash[:]) {
		t.Fatalf("large.bin sha256 mismatch")
	}
	if largeInfo.ModTime().Sub(modTimeOld).Abs() > 2*time.Second {
		t.Fatalf("large.bin modtime = %v, want %v", largeInfo.ModTime(), modTimeOld)
	}
}

func TestFolderTransferPathTraversalRejected(t *testing.T) {
	badFiles := [][]FileInfo{
		{{Name: "evil.txt", FolderRemote: "../outside", Size: 1}},
		{{Name: "../evil.txt", FolderRemote: "ok", Size: 1}},
		{{Name: "evil.txt", FolderRemote: "/abs/path", Size: 1}},
	}
	for i, files := range badFiles {
		if _, _, err := validateReceiveMetadata(files, nil); err == nil {
			t.Fatalf("case %d: expected path traversal rejection, got nil", i)
		}
	}
	badFolders := [][]FileInfo{
		{{FolderRemote: "../../outside"}},
		{{FolderRemote: "/etc/evil"}},
	}
	for i, folders := range badFolders {
		if _, _, err := validateReceiveMetadata(nil, folders); err == nil {
			t.Fatalf("folder case %d: expected path traversal rejection, got nil", i)
		}
	}
}

func TestFolderTransferSymlinkLoopSkippedSafely(t *testing.T) {
	root := t.TempDir()
	sub := filepath.Join(root, "sub")
	if err := os.MkdirAll(sub, 0o755); err != nil {
		t.Fatal(err)
	}
	regular := filepath.Join(sub, "ok.txt")
	if err := os.WriteFile(regular, []byte("ok"), 0o644); err != nil {
		t.Fatal(err)
	}

	loopA := filepath.Join(sub, "loop_a")
	loopB := filepath.Join(sub, "loop_b")
	if err := os.Symlink("loop_b", loopA); err != nil {
		t.Skipf("symlink creation not permitted in this environment: %v", err)
	}
	if err := os.Symlink("loop_a", loopB); err != nil {
		t.Skipf("symlink creation not permitted in this environment: %v", err)
	}
	escape := filepath.Join(sub, "escape")
	if err := os.Symlink(filepath.Join("..", "..", "outside"), escape); err != nil {
		t.Skipf("symlink creation not permitted in this environment: %v", err)
	}

	files, _, _, err := GetFilesInfo([]string{root}, false, false, nil)
	if err != nil {
		t.Fatalf("GetFilesInfo failed on symlink loop/escape: %v", err)
	}
	if len(files) != 1 || files[0].Name != "ok.txt" {
		t.Fatalf("expected only ok.txt to be collected, got %+v", files)
	}
}
