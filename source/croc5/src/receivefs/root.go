package receivefs

import (
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path"
	"path/filepath"
	"strings"
	"time"
)

// TrashDirName is the receiver-owned directory where deleted sync files are
// moved instead of being permanently removed.
const TrashDirName = ".croc-trash"

// Root performs receive operations relative to one opened destination root.
// os.Root keeps operations contained even when path components are replaced
// concurrently.
type Root struct {
	root *os.Root
	name string
}

// OpenRoot opens an existing destination directory.
func OpenRoot(name string) (*Root, error) {
	absolute, err := filepath.Abs(name)
	if err != nil {
		return nil, fmt.Errorf("resolve receive root: %w", err)
	}
	opened, err := os.OpenRoot(absolute)
	if err != nil {
		return nil, fmt.Errorf("open receive root: %w", err)
	}
	return &Root{root: opened, name: absolute}, nil
}

func (r *Root) Close() error { return r.root.Close() }
func (r *Root) Name() string { return r.name }

func native(name string, allowRoot bool) (string, error) {
	clean, err := Normalize(name, allowRoot)
	if err != nil {
		return "", err
	}
	return filepath.FromSlash(clean), nil
}

func (r *Root) Open(name string) (*os.File, error) {
	clean, err := native(name, false)
	if err != nil {
		return nil, err
	}
	if err = r.RejectSymlinkPath(name); err != nil {
		return nil, err
	}
	return r.root.Open(clean)
}

// OpenFile opens a validated path while preserving os.OpenFile flag behavior.
func (r *Root) OpenFile(name string, flag int, perm fs.FileMode) (*os.File, error) {
	clean, err := native(name, false)
	if err != nil {
		return nil, err
	}
	if err = r.RejectSymlinkPath(name); err != nil {
		return nil, err
	}
	return r.root.OpenFile(clean, flag, perm.Perm())
}

func (r *Root) Lstat(name string) (fs.FileInfo, error) {
	clean, err := native(name, true)
	if err != nil {
		return nil, err
	}
	return r.root.Lstat(clean)
}

// Readlink reads the link itself without following its target.
func (r *Root) Readlink(name string) (string, error) {
	clean, err := native(name, false)
	if err != nil {
		return "", err
	}
	if err = r.RejectSymlinkPath(path.Dir(name)); err != nil {
		return "", err
	}
	target, err := r.root.Readlink(clean)
	return filepath.ToSlash(target), err
}

func (r *Root) Stat(name string) (fs.FileInfo, error) {
	clean, err := native(name, true)
	if err != nil {
		return nil, err
	}
	return r.root.Stat(clean)
}

func (r *Root) MkdirAll(name string, perm fs.FileMode) error {
	clean, err := native(name, true)
	if err != nil {
		return err
	}
	if clean == "." {
		return nil
	}
	if err = r.RejectSymlinkPath(name); err != nil {
		return err
	}
	return r.root.MkdirAll(clean, perm.Perm())
}

func (r *Root) Remove(name string) error {
	clean, err := native(name, false)
	if err != nil {
		return err
	}
	return r.root.Remove(clean)
}

func (r *Root) RemoveAll(name string) error {
	clean, err := native(name, false)
	if err != nil {
		return err
	}
	return r.root.RemoveAll(clean)
}

func (r *Root) Rename(oldName, newName string) error {
	oldClean, err := native(oldName, false)
	if err != nil {
		return err
	}
	newClean, err := native(newName, false)
	if err != nil {
		return err
	}
	if err = r.RejectSymlinkPath(path.Dir(newName)); err != nil {
		return err
	}
	return r.root.Rename(oldClean, newClean)
}

// PublishNew publishes a staged regular file without replacing a destination
// that appeared after preflight. Link supplies an atomic no-replace operation;
// both names remain scoped to the receive root.
func (r *Root) PublishNew(staged, destination string) error {
	oldClean, err := native(staged, false)
	if err != nil {
		return err
	}
	newClean, err := native(destination, false)
	if err != nil {
		return err
	}
	if err = r.RejectSymlinkPath(staged); err != nil {
		return err
	}
	if err = r.RejectSymlinkPath(destination); err != nil {
		return err
	}
	if err = r.root.Link(oldClean, newClean); err != nil {
		return err
	}
	return r.root.Remove(oldClean)
}

func (r *Root) Symlink(target, name string) error {
	cleanName, err := native(name, false)
	if err != nil {
		return err
	}
	cleanTarget, err := Normalize(target, false)
	if err != nil {
		return fmt.Errorf("unsafe symlink target: %w", err)
	}
	if err = r.RejectSymlinkPath(path.Dir(name)); err != nil {
		return err
	}
	return r.root.Symlink(filepath.FromSlash(cleanTarget), cleanName)
}

func (r *Root) Chtimes(name string, atime, mtime time.Time) error {
	clean, err := native(name, false)
	if err != nil {
		return err
	}
	return r.root.Chtimes(clean, atime, mtime)
}

// Chmod updates the permission bits of a file or directory within the receive root.
func (r *Root) Chmod(name string, mode os.FileMode) error {
	clean, err := native(name, false)
	if err != nil {
		return err
	}
	return r.root.Chmod(clean, mode.Perm())
}

// IsEmptyDir reports whether name inside the receive root is an empty directory.
func (r *Root) IsEmptyDir(name string) (bool, error) {
	clean, err := native(name, false)
	if err != nil {
		return false, err
	}
	f, err := r.root.Open(clean)
	if err != nil {
		return false, err
	}
	defer f.Close()
	_, err = f.Readdirnames(1)
	if errors.Is(err, io.EOF) {
		return true, nil
	}
	return false, err
}

// RejectSymlinkPath preserves croc's refusal of existing symlink components.
// The subsequent os.Root operation supplies containment if a component changes
// after this inspection.
func (r *Root) RejectSymlinkPath(name string) error {
	clean, err := Normalize(name, true)
	if err != nil {
		return err
	}
	if clean == "." {
		return nil
	}
	current := ""
	for _, component := range splitPath(clean) {
		current = path.Join(current, component)
		info, statErr := r.root.Lstat(filepath.FromSlash(current))
		if errors.Is(statErr, fs.ErrNotExist) {
			return nil
		}
		if statErr != nil {
			return fmt.Errorf("inspect destination %q: %w", current, statErr)
		}
		if info.Mode()&os.ModeSymlink != 0 {
			return fmt.Errorf("refusing to open symlink destination path component %q", current)
		}
	}
	return nil
}

func splitPath(name string) []string {
	if name == "." || name == "" {
		return nil
	}
	var parts []string
	for name != "." && name != "/" {
		parts = append([]string{path.Base(name)}, parts...)
		name = path.Dir(name)
	}
	return parts
}

// CreateTemp creates an exclusive random file below dir and returns its
// root-relative slash path.
func (r *Root) CreateTemp(dir, prefix string, perm fs.FileMode) (*os.File, string, error) {
	cleanDir, err := Normalize(dir, true)
	if err != nil {
		return nil, "", err
	}
	if err = r.MkdirAll(cleanDir, 0o700); err != nil {
		return nil, "", err
	}
	for range 100 {
		var random [12]byte
		if _, err = rand.Read(random[:]); err != nil {
			return nil, "", fmt.Errorf("generate temporary filename: %w", err)
		}
		name := prefix + hex.EncodeToString(random[:])
		if cleanDir != "." {
			name = path.Join(cleanDir, name)
		}
		file, openErr := r.OpenFile(name, os.O_RDWR|os.O_CREATE|os.O_EXCL, perm)
		if errors.Is(openErr, fs.ErrExist) {
			continue
		}
		if openErr != nil {
			return nil, "", openErr
		}
		return file, name, nil
	}
	return nil, "", errors.New("could not allocate a unique temporary file")
}

// CreateTempDir creates an exclusive private directory below dir and returns
// its root-relative slash path.
func (r *Root) CreateTempDir(dir, prefix string) (string, error) {
	cleanDir, err := Normalize(dir, true)
	if err != nil {
		return "", err
	}
	if err = r.MkdirAll(cleanDir, 0o700); err != nil {
		return "", err
	}
	for range 100 {
		var random [12]byte
		if _, err = rand.Read(random[:]); err != nil {
			return "", fmt.Errorf("generate temporary directory name: %w", err)
		}
		name := prefix + hex.EncodeToString(random[:])
		if cleanDir != "." {
			name = path.Join(cleanDir, name)
		}
		cleanName, cleanErr := native(name, false)
		if cleanErr != nil {
			return "", cleanErr
		}
		mkdirErr := r.root.Mkdir(cleanName, 0o700)
		if errors.Is(mkdirErr, fs.ErrExist) {
			continue
		}
		if mkdirErr != nil {
			return "", mkdirErr
		}
		return name, nil
	}
	return "", errors.New("could not allocate a unique temporary directory")
}

// WriteFileAtomic writes, syncs, and renames a private file over name.
func (r *Root) WriteFileAtomic(name string, data []byte, perm fs.FileMode) error {
	clean, err := Normalize(name, false)
	if err != nil {
		return err
	}
	dir := path.Dir(clean)
	temp, tempName, err := r.CreateTemp(dir, ".croc-write-", 0o600)
	if err != nil {
		return err
	}
	defer r.Remove(tempName)
	if _, err = temp.Write(data); err != nil {
		temp.Close()
		return err
	}
	if err = temp.Chmod(perm.Perm()); err != nil {
		temp.Close()
		return err
	}
	if err = temp.Sync(); err != nil {
		temp.Close()
		return err
	}
	if err = temp.Close(); err != nil {
		return err
	}
	return r.Rename(tempName, clean)
}

// ReadDir reads the named directory within the receive root without following
// symlink path components.
func (r *Root) ReadDir(name string) ([]fs.DirEntry, error) {
	clean, err := Normalize(name, true)
	if err != nil {
		return nil, err
	}
	if err = r.RejectSymlinkPath(clean); err != nil {
		return nil, err
	}
	nativeName := filepath.FromSlash(clean)
	f, err := r.root.Open(nativeName)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	return f.ReadDir(-1)
}

// MoveToTrash safely moves relPath into trashDir (e.g. ".croc-trash/<ts>")
// while preserving its relative directory structure inside the trash root.
func (r *Root) MoveToTrash(relPath, trashDir string) error {
	cleanRel, err := Normalize(relPath, false)
	if err != nil {
		return err
	}
	cleanTrash, err := Normalize(trashDir, false)
	if err != nil {
		return err
	}
	if cleanTrash == TrashDirName || !strings.HasPrefix(cleanTrash, TrashDirName+"/") {
		return fmt.Errorf("%w: invalid trash root %q", ErrUnsafePath, trashDir)
	}
	if cleanRel == TrashDirName || strings.HasPrefix(cleanRel, TrashDirName+"/") {
		return fmt.Errorf("%w: refusing to trash %q", ErrUnsafePath, relPath)
	}
	if err = r.RejectSymlinkPath(path.Dir(cleanRel)); err != nil {
		return err
	}
	dest := path.Join(cleanTrash, cleanRel)
	if err = r.MkdirAll(path.Dir(dest), 0o700); err != nil {
		return err
	}
	return r.Rename(cleanRel, dest)
}

// RemoveEmptyDir removes an empty directory within the receive root. It
// refuses to remove regular files, symlinks, or the trash directory.
func (r *Root) RemoveEmptyDir(name string) error {
	clean, err := Normalize(name, false)
	if err != nil {
		return err
	}
	if clean == TrashDirName || strings.HasPrefix(clean, TrashDirName+"/") {
		return fmt.Errorf("%w: refusing to remove trash directory %q", ErrUnsafePath, name)
	}
	if err = r.RejectSymlinkPath(clean); err != nil {
		return err
	}
	info, err := r.Lstat(clean)
	if err != nil {
		return err
	}
	if !info.IsDir() {
		return fmt.Errorf("%w: %q is not a directory", ErrUnsafePath, name)
	}
	return r.Remove(clean)
}

// ReadFile reads the contents of a regular file within the receive root.
func (r *Root) ReadFile(name string) ([]byte, error) {
	f, err := r.Open(name)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	return io.ReadAll(f)
}

// ListResumeCheckpoints returns the filenames of all resume checkpoint files
// in the receive root directory.
func (r *Root) ListResumeCheckpoints() ([]string, error) {
	entries, err := r.ReadDir(".")
	if err != nil {
		return nil, err
	}
	var checkpoints []string
	for _, entry := range entries {
		name := entry.Name()
		if !entry.Type().IsRegular() {
			continue
		}
		if strings.HasPrefix(name, ".croc-resume-") && strings.HasSuffix(name, ".json") {
			checkpoints = append(checkpoints, name)
		}
	}
	return checkpoints, nil
}
