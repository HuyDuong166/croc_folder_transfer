package croc

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path"
	"path/filepath"
	"sort"
	"strings"

	"github.com/schollz/croc/v11/src/receivefs"
	"github.com/schollz/croc/v11/src/utils"
)

// receiveUpdate keeps new content private until the entire receive completes.
// The journal is independent of chunk checkpoints: a process may stop between
// moving an old destination aside and publishing its replacement.
type receiveUpdate struct {
	Dir        string                         `json:"-"`
	Direct     bool                           `json:"direct"`
	Committed  bool                           `json:"committed,omitempty"`
	Publishing bool                           `json:"publishing"`
	Renamed    map[string]string              `json:"renamed,omitempty"`
	Entries    map[string]*receiveUpdateEntry `json:"entries"`
}

type receiveUpdateEntry struct {
	Info   FileInfo `json:"info"`
	Moving bool     `json:"moving,omitempty"`
	HadOld bool     `json:"had_old,omitempty"`
}

var receiveAvailableBytes = func(root *receivefs.Root) (uint64, error) { return root.AvailableBytes() }

func updatePathKey(destination string) string {
	sum := sha256.Sum256([]byte(destination))
	return hex.EncodeToString(sum[:])
}
func (u *receiveUpdate) stage(destination string) string {
	return path.Join(u.Dir, "new", updatePathKey(destination))
}
func (u *receiveUpdate) backup(destination string) string {
	return path.Join(u.Dir, "old", updatePathKey(destination))
}
func (u *receiveUpdate) keys() []string {
	keys := make([]string, 0, len(u.Entries))
	for key := range u.Entries {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	return keys
}

var receiveUpdateWriteJournal = func(root *receivefs.Root, name string, data []byte) error {
	return root.WriteFileAtomic(name, data, 0o600)
}

func isReceiveUpdatePath(name string) bool {
	for _, component := range strings.Split(name, "/") {
		if strings.HasPrefix(strings.ToLower(component), ".croc-update-") {
			return true
		}
	}
	return false
}

func (c *Client) recordReceiveRename(original, destination string) error {
	u := c.receiveUpdate
	if u == nil {
		return nil
	}
	if u.Renamed == nil {
		u.Renamed = make(map[string]string)
	}
	u.Renamed[original] = destination
	root, err := c.receiveFilesystem()
	if err != nil {
		return err
	}
	return u.save(root)
}

func (c *Client) createReceiveBundleSpool() (*os.File, error) {
	if c.receiveUpdate == nil {
		return os.CreateTemp("", "croc-bundle-receive-*")
	}
	root, err := c.receiveFilesystem()
	if err != nil {
		return nil, err
	}
	f, _, err := root.CreateTemp(c.receiveUpdate.Dir, "bundle-", 0o600)
	if receivefs.IsNoSpace(err) && !c.receiveUpdate.Direct {
		if fallbackErr := c.fallbackReceiveUpdate(); fallbackErr != nil {
			return nil, errors.Join(err, fallbackErr)
		}
		f, _, err = root.CreateTemp(c.receiveUpdate.Dir, "bundle-", 0o600)
	}
	return f, err
}

func (u *receiveUpdate) save(root *receivefs.Root) error {
	data, err := json.Marshal(u)
	if err != nil {
		return err
	}
	return receiveUpdateWriteJournal(root, path.Join(u.Dir, "journal.json"), data)
}

func (c *Client) initReceiveUpdate() error {
	if c.Options.IsSender || c.Options.Stdout || c.Options.SendingText || c.receiveUpdate != nil {
		return nil
	}
	root, err := c.receiveFilesystem()
	if err != nil {
		return err
	}
	dir := ".croc-update-" + resumeSessionID("update", c.Options.SharedSecret)
	if err := root.RejectSymlinkPath(dir); err != nil {
		return err
	}
	u := &receiveUpdate{Dir: dir, Entries: make(map[string]*receiveUpdateEntry)}
	f, err := root.Open(path.Join(dir, "journal.json"))
	if err == nil {
		decodeErr := json.NewDecoder(f).Decode(u)
		closeErr := f.Close()
		if err := errors.Join(decodeErr, closeErr); err != nil {
			return fmt.Errorf("read receive update journal: %w", err)
		}
		u.Dir = dir
		if u.Entries == nil {
			return errors.New("invalid receive update journal")
		}
		for destination, entry := range u.Entries {
			normalized, err := receivefs.Normalize(destination, false)
			if err != nil || normalized != destination || isReceiveUpdatePath(destination) || entry == nil || path.Join(entry.Info.FolderRemote, entry.Info.Name) != destination {
				return errors.New("invalid receive update journal destination")
			}
		}
	} else if !os.IsNotExist(err) {
		return err
	}
	// Restore receiver-local --rename choices before comparing manifests.
	for original, destination := range u.Renamed {
		_, cleanOriginal, err := normalizeReceiveFilePath(path.Dir(original), path.Base(original))
		if err != nil || cleanOriginal != original || path.Dir(original) != path.Dir(destination) {
			return errors.New("invalid receive rename journal")
		}
		_, cleanDestination, err := normalizeReceiveFilePath(path.Dir(destination), path.Base(destination))
		if err != nil || cleanDestination != destination {
			return errors.New("invalid receive rename journal")
		}
		found := false
		for i, info := range c.FilesToTransfer {
			if path.Join(info.FolderRemote, info.Name) == original {
				c.FilesToTransfer[i].Name = path.Base(destination)
				found = true
				break
			}
		}
		if !found {
			return fmt.Errorf("receive rename manifest changed for %q", original)
		}
	}
	if _, _, err := validateReceiveMetadata(c.FilesToTransfer, c.EmptyFoldersToTransfer); err != nil {
		return err
	}
	if !u.Committed {
		expected := make(map[string]FileInfo, len(c.FilesToTransfer))
		for _, info := range c.FilesToTransfer {
			expected[path.Join(info.FolderRemote, info.Name)] = info
		}
		for destination, entry := range u.Entries {
			info, ok := expected[destination]
			if !ok || info.Size != entry.Info.Size || info.Symlink != entry.Info.Symlink || info.Mode != entry.Info.Mode || (len(info.Hash) > 0 && !bytes.Equal(info.Hash, entry.Info.Hash)) {
				return fmt.Errorf("receive update manifest changed for %q; use a new transfer code", destination)
			}
		}
	}
	if u.Committed {
		if err := root.RemoveAll(dir); err != nil {
			return err
		}
		u = &receiveUpdate{Dir: dir, Entries: make(map[string]*receiveUpdateEntry)}
	}
	if err := root.MkdirAll(path.Join(dir, "new"), 0o700); err != nil {
		return err
	}
	if err := root.MkdirAll(path.Join(dir, "old"), 0o700); err != nil {
		return err
	}
	c.receiveUpdate = u
	// Reserve a small amount of real space so a disk-full transition can
	// still persist its journal before any old file is removed.
	reserveName := path.Join(dir, "reserve")
	if reserve, err := root.OpenFile(reserveName, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600); err == nil {
		_, writeErr := reserve.Write(make([]byte, 64*1024))
		closeErr := reserve.Close()
		if err := errors.Join(writeErr, closeErr); err != nil {
			_ = root.Remove(reserveName)
			if !receivefs.IsNoSpace(err) {
				return err
			}
		}
	} else if !os.IsExist(err) && !receivefs.IsNoSpace(err) {
		return err
	}
	if u.Publishing {
		if err := u.rollback(root); err != nil {
			return err
		}
	}
	if u.Direct {
		// A disk-full fallback may itself have been interrupted between renames.
		if err := c.migrateUpdateToDirect(root); err != nil {
			return err
		}
	}
	if err := u.save(root); err != nil {
		if receivefs.IsNoSpace(err) && len(u.Entries) == 0 {
			return c.fallbackReceiveUpdate()
		}
		return err
	}
	return nil
}

// receiveDataPath is read-only: preflight may compare retained staged data,
// but it must not register skipped files or create stages for unchanged files.
func (c *Client) receiveDataPath(index int) string {
	file := c.FilesToTransfer[index]
	destination := path.Join(file.FolderRemote, file.Name)
	u := c.receiveUpdate
	if u != nil && !u.Direct {
		if entry := u.Entries[destination]; entry != nil && sameUpdateFile(entry.Info, file) {
			root, err := c.receiveFilesystem()
			if err == nil {
				if _, err := root.Lstat(u.stage(destination)); err == nil {
					return u.stage(destination)
				}
			}
		}
	}
	return destination
}
func sameUpdateFile(a, b FileInfo) bool {
	return a.Size == b.Size && a.Symlink == b.Symlink && a.Mode == b.Mode && bytes.Equal(a.Hash, b.Hash)
}

func (c *Client) receiveUpdatePath(index int) (string, error) {
	file := c.FilesToTransfer[index]
	destination, err := receivefs.Normalize(path.Join(file.FolderRemote, file.Name), false)
	if err != nil {
		return "", err
	}
	u := c.receiveUpdate
	if u == nil {
		return destination, nil
	}
	root, err := c.receiveFilesystem()
	if err != nil {
		return "", err
	}
	if entry := u.Entries[destination]; entry != nil {
		if !sameUpdateFile(entry.Info, file) {
			return "", fmt.Errorf("receive update metadata changed for %q; use a new transfer code", destination)
		}
	} else {
		u.Entries[destination] = &receiveUpdateEntry{Info: file}
		if err := u.save(root); err != nil {
			if receivefs.IsNoSpace(err) && !u.Direct {
				if fallbackErr := c.fallbackReceiveUpdate(); fallbackErr != nil {
					return "", errors.Join(err, fallbackErr)
				}
			} else if !receivefs.IsNoSpace(err) || !u.Direct {
				return "", err
			}
		}
	}
	if u.Direct {
		return destination, nil
	}
	stage := u.stage(destination)
	if _, err := root.Lstat(stage); os.IsNotExist(err) && file.Size > 0 {
		available, capacityErr := receiveAvailableBytes(root)
		if capacityErr == nil && available < uint64(file.Size) {
			if err := c.fallbackReceiveUpdate(); err != nil {
				return "", err
			}
			return destination, nil
		}
	}
	return stage, nil
}

func (c *Client) verifyReceiveUpdateFile(root *receivefs.Root, name string, info FileInfo) error {
	stat, err := root.Lstat(name)
	if err != nil {
		return err
	}
	if info.Symlink != "" {
		target, err := root.Readlink(name)
		if err != nil {
			return err
		}
		if target != info.Symlink {
			return fmt.Errorf("received symlink mismatch: %s", info.Name)
		}
		return nil
	}
	if !stat.Mode().IsRegular() || stat.Size() != info.Size {
		return fmt.Errorf("received file size/type mismatch: %s", info.Name)
	}
	if info.Size > 0 {
		if err := root.RejectSymlinkPath(name); err != nil {
			return err
		}
		hash, err := utils.HashFileCtx(c.clientContext(), filepath.Join(root.Name(), filepath.FromSlash(name)), c.Options.HashAlgorithm)
		if err != nil {
			return err
		}
		if len(info.Hash) == 0 || !bytes.Equal(hash, info.Hash) {
			return fmt.Errorf("received file hash mismatch: %s", info.Name)
		}
	}
	if err := root.Chmod(name, info.Mode.Perm()); err != nil {
		return err
	}
	if !info.ModTime.IsZero() {
		return root.Chtimes(name, info.ModTime, info.ModTime)
	}
	return nil
}

func (c *Client) finishReceiveUpdate() error {
	err := c.finishReceiveUpdateOnce()
	u := c.receiveUpdate
	if receivefs.IsNoSpace(err) && u != nil && !u.Direct && !u.Publishing && !u.Committed {
		if fallbackErr := c.fallbackReceiveUpdate(); fallbackErr != nil {
			return errors.Join(err, fallbackErr)
		}
		return c.finishReceiveUpdateOnce()
	}
	return err
}

func (c *Client) finishReceiveUpdateOnce() error {
	u := c.receiveUpdate
	if u == nil {
		return nil
	}
	root, err := c.receiveFilesystem()
	if err != nil {
		return err
	}
	// Verify ALL replacements before touching ANY old destination.
	for _, destination := range u.keys() {
		name := destination
		if !u.Direct {
			name = u.stage(destination)
		}
		if err := c.verifyReceiveUpdateFile(root, name, u.Entries[destination].Info); err != nil {
			return err
		}
	}
	if !u.Direct {
		u.Publishing = true
		if err := u.save(root); err != nil {
			u.Publishing = false
			return err
		}
		for _, destination := range u.keys() {
			entry := u.Entries[destination]
			stat, statErr := root.Lstat(destination)
			if statErr != nil && !os.IsNotExist(statErr) {
				return errors.Join(statErr, u.rollback(root))
			}
			if statErr == nil && stat.IsDir() {
				return errors.Join(fmt.Errorf("cannot replace directory with file: %s", destination), u.rollback(root))
			}
			entry.HadOld, entry.Moving = statErr == nil, true
			if err := u.save(root); err != nil {
				return errors.Join(err, u.rollback(root))
			}
			if err := root.MkdirAll(path.Dir(destination), 0o755); err != nil {
				return errors.Join(err, u.rollback(root))
			}
			if entry.HadOld {
				if err := root.Rename(destination, u.backup(destination)); err != nil {
					return errors.Join(err, u.rollback(root))
				}
			}
			if err := root.Rename(u.stage(destination), destination); err != nil {
				return errors.Join(err, u.rollback(root))
			}
		}
	}
	// Publish empty directories only when file reception is complete as well.
	for i := range c.EmptyFoldersToTransfer {
		if err := c.createEmptyFolderNow(i); err != nil {
			if !u.Direct {
				return errors.Join(err, u.rollback(root))
			}
			return err
		}
	}
	// Record completion BEFORE removing backups. A restart must never roll back
	// an already committed update whose backups were partly cleaned up.
	u.Publishing, u.Committed = false, true
	if err := u.save(root); err != nil {
		u.Committed = false
		if !u.Direct {
			u.Publishing = true
			return errors.Join(err, u.rollback(root))
		}
		return err
	}
	if err := root.RemoveAll(u.Dir); err != nil {
		return err
	}
	c.receiveUpdate = nil
	return nil
}

func (u *receiveUpdate) rollback(root *receivefs.Root) error {
	keys := u.keys()
	for i := len(keys) - 1; i >= 0; i-- {
		destination := keys[i]
		entry := u.Entries[destination]
		if !entry.Moving {
			continue
		}
		_, backupErr := root.Lstat(u.backup(destination))
		_, stageErr := root.Lstat(u.stage(destination))
		if backupErr == nil || (!entry.HadOld && os.IsNotExist(stageErr)) {
			if _, err := root.Lstat(destination); err == nil && os.IsNotExist(stageErr) {
				if err := root.Rename(destination, u.stage(destination)); err != nil {
					return err
				}
			}
			if backupErr == nil {
				if err := root.Rename(u.backup(destination), destination); err != nil {
					return err
				}
			}
		} else if !os.IsNotExist(backupErr) {
			return backupErr
		}
		entry.Moving, entry.HadOld = false, false
	}
	u.Publishing = false
	return u.save(root)
}

// fallbackReceiveUpdate is only called for insufficient capacity or ENOSPC.
// It intentionally relinquishes old-version protection, as requested by the
// user. Rename preserves sparse files, chunk offsets and already received data.
// Caller must serialize against chunk writes and close any active bundle stage.
func (c *Client) fallbackReceiveUpdate() error {
	u := c.receiveUpdate
	if u == nil || u.Direct {
		return nil
	}
	root, err := c.receiveFilesystem()
	if err != nil {
		return err
	}
	if err := root.Remove(path.Join(u.Dir, "reserve")); err != nil && !os.IsNotExist(err) {
		return err
	}
	fmt.Fprintln(os.Stderr, "Warning: insufficient disk space; switching this transfer to direct overwrite. Old files will no longer be protected if the transfer is interrupted.")
	reopen := c.CurrentFile != nil && !c.CurrentFileIsClosed
	if reopen {
		if err := c.CurrentFile.Close(); err != nil {
			return err
		}
	}
	u.Direct = true
	if err := u.save(root); err != nil {
		u.Direct = false
		return err
	}
	if err := c.migrateUpdateToDirect(root); err != nil {
		return err
	}
	if reopen {
		destination := path.Join(c.FilesToTransfer[c.FilesToTransferCurrentNum].FolderRemote, c.FilesToTransfer[c.FilesToTransferCurrentNum].Name)
		c.CurrentFile, err = root.OpenFile(destination, os.O_RDWR, 0)
	}
	return err
}

func (c *Client) migrateUpdateToDirect(root *receivefs.Root) error {
	u := c.receiveUpdate
	for _, destination := range u.keys() {
		stage := u.stage(destination)
		if _, err := root.Lstat(stage); os.IsNotExist(err) {
			continue
		} else if err != nil {
			return err
		}
		if err := root.MkdirAll(path.Dir(destination), 0o755); err != nil {
			return err
		}
		// Replace by rename: the old allocation is released on success.
		// Do not delete first: EXDEV, permission errors or a conflicting
		// directory must leave that destination in place.
		if err := root.Rename(stage, destination); err != nil {
			return err
		}
	}
	return nil
}

var receiveChunkWriteAt = func(file *os.File, data []byte, offset int64) (int, error) {
	return file.WriteAt(data, offset)
}

// The receive mutex must be held: fallback can replace the open file handle.
func (c *Client) writeReceiveUpdateChunk(data []byte, offset int64) (*os.File, error) {
	file := c.CurrentFile
	_, err := receiveChunkWriteAt(file, data, offset)
	if receivefs.IsNoSpace(err) && c.receiveUpdate != nil && !c.receiveUpdate.Direct {
		if fallbackErr := c.fallbackReceiveUpdate(); fallbackErr != nil {
			return file, errors.Join(err, fallbackErr)
		}
		file = c.CurrentFile
		_, err = receiveChunkWriteAt(file, data, offset)
	}
	return file, err
}
