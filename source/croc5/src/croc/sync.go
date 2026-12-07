package croc

import (
	"bytes"
	"fmt"
	"io"
	"os"
	"path"
	"sort"
	"strings"
	"time"

	log "github.com/schollz/croc/v11/src/logger"
	"github.com/schollz/croc/v11/src/receivefs"
)

func hasTrashComponent(rel string) bool {
	for _, comp := range strings.Split(rel, "/") {
		if comp == "" || comp == "." {
			continue
		}
		if receivefs.IsTrashComponent(comp) {
			return true
		}
	}
	return false
}

func isCrocInternalName(name string) bool {
	return receivefs.IsTrashComponent(name) ||
		strings.HasPrefix(name, ".croc-") ||
		strings.HasPrefix(name, "croc-bundle-")
}

func deriveSyncRoots(files, emptyFolders []FileInfo) []string {
	seen := make(map[string]struct{})
	addRoot := func(folder string) {
		clean, err := receivefs.Normalize(folder, true)
		if err != nil || clean == "." || clean == "" {
			return
		}
		top := strings.SplitN(clean, "/", 2)[0]
		if top == "" || top == "." || receivefs.IsTrashComponent(top) {
			return
		}
		seen[top] = struct{}{}
	}
	for _, f := range files {
		addRoot(f.FolderRemote)
	}
	for _, d := range emptyFolders {
		addRoot(d.FolderRemote)
	}
	roots := make([]string, 0, len(seen))
	for r := range seen {
		roots = append(roots, r)
	}
	sort.Strings(roots)
	return roots
}

func validateSyncRoots(roots []string) ([]string, error) {
	if len(roots) == 0 {
		return nil, nil
	}
	seen := make(map[string]struct{}, len(roots))
	validated := make([]string, 0, len(roots))
	for _, r := range roots {
		clean, err := receivefs.Normalize(r, false)
		if err != nil {
			return nil, fmt.Errorf("invalid sync root %q: %w", r, err)
		}
		if hasTrashComponent(clean) {
			return nil, fmt.Errorf("%w: sync root %q", receivefs.ErrSensitivePath, r)
		}
		if _, ok := seen[clean]; ok {
			continue
		}
		seen[clean] = struct{}{}
		validated = append(validated, clean)
	}
	sort.Strings(validated)
	return validated, nil
}

func (c *Client) applySyncTrashCleanup() error {
	if !c.Options.Sync || len(c.syncRoots) == 0 {
		return nil
	}
	root, err := c.receiveFilesystem()
	if err != nil {
		return err
	}

	desiredFiles := make(map[string]struct{}, len(c.FilesToTransfer))
	desiredDirs := make(map[string]struct{}, len(c.EmptyFoldersToTransfer)+len(c.syncRoots))

	addAncestors := func(rel string) {
		for dir := path.Dir(rel); dir != "." && dir != "/" && dir != ""; dir = path.Dir(dir) {
			desiredDirs[receivefs.CollisionKey(dir)] = struct{}{}
		}
	}

	for _, f := range c.FilesToTransfer {
		rel := f.RelativePath()
		if clean, normErr := receivefs.Normalize(rel, false); normErr == nil {
			desiredFiles[receivefs.CollisionKey(clean)] = struct{}{}
			addAncestors(clean)
		}
	}
	for _, d := range c.EmptyFoldersToTransfer {
		if clean, normErr := receivefs.Normalize(d.FolderRemote, false); normErr == nil {
			desiredDirs[receivefs.CollisionKey(clean)] = struct{}{}
			addAncestors(clean)
		}
	}
	for _, sr := range c.syncRoots {
		desiredDirs[receivefs.CollisionKey(sr)] = struct{}{}
	}

	trashDir := path.Join(receivefs.TrashDirName, time.Now().UTC().Format("20060102T150405.000000000Z"))

	var walkDir func(dir string) error
	walkDir = func(dir string) error {
		entries, readErr := root.ReadDir(dir)
		if os.IsNotExist(readErr) {
			return nil
		}
		if readErr != nil {
			return readErr
		}
		for _, entry := range entries {
			name := entry.Name()
			if isCrocInternalName(name) {
				continue
			}
			rel := path.Join(dir, name)
			key := receivefs.CollisionKey(rel)

			if entry.Type()&os.ModeSymlink != 0 {
				if _, keep := desiredFiles[key]; !keep {
					log.Debugf("sync trash symlink %s -> %s", rel, trashDir)
					if err := root.MoveToTrash(rel, trashDir); err != nil {
						return err
					}
				}
				continue
			}
			if entry.IsDir() {
				if err := walkDir(rel); err != nil {
					return err
				}
				if _, keepDir := desiredDirs[key]; !keepDir {
					empty, emptyErr := root.IsEmptyDir(rel)
					if emptyErr == nil && empty {
						if err := root.RemoveEmptyDir(rel); err != nil {
							return err
						}
					}
				}
				continue
			}
			if _, keep := desiredFiles[key]; !keep {
				log.Debugf("sync trash file %s -> %s", rel, trashDir)
				if err := root.MoveToTrash(rel, trashDir); err != nil {
					return err
				}
			}
		}
		return nil
	}

	for _, syncRoot := range c.syncRoots {
		if err := walkDir(syncRoot); err != nil {
			return fmt.Errorf("sync trash cleanup for %q: %w", syncRoot, err)
		}
	}
	return nil
}

type syncSummary struct {
	Added   []string
	Updated []string
	Deleted []string
}

func (c *Client) buildSyncSummary() (syncSummary, error) {
	var summary syncSummary
	if !c.Options.Sync {
		return summary, nil
	}
	root, err := c.receiveFilesystem()
	if err != nil {
		return summary, err
	}

	desiredFiles := make(map[string]struct{}, len(c.FilesToTransfer))
	desiredDirs := make(map[string]struct{}, len(c.EmptyFoldersToTransfer)+len(c.syncRoots))
	addAncestors := func(rel string) {
		for dir := path.Dir(rel); dir != "." && dir != "/" && dir != ""; dir = path.Dir(dir) {
			desiredDirs[receivefs.CollisionKey(dir)] = struct{}{}
		}
	}

	for _, f := range c.FilesToTransfer {
		rel := f.RelativePath()
		clean, normErr := receivefs.Normalize(rel, false)
		if normErr != nil {
			continue
		}
		desiredFiles[receivefs.CollisionKey(clean)] = struct{}{}
		addAncestors(clean)

		stat, statErr := root.Lstat(clean)
		if os.IsNotExist(statErr) {
			summary.Added = append(summary.Added, clean)
			continue
		}
		if statErr != nil {
			continue
		}
		if f.Symlink != "" {
			if stat.Mode()&os.ModeSymlink == 0 {
				summary.Updated = append(summary.Updated, clean)
				continue
			}
			target, linkErr := root.Readlink(clean)
			if linkErr != nil || target != f.Symlink {
				summary.Updated = append(summary.Updated, clean)
			}
			continue
		}
		if !stat.Mode().IsRegular() || stat.Size() != f.Size {
			summary.Updated = append(summary.Updated, clean)
			continue
		}
		if f.Size > 0 && len(f.Hash) > 0 {
			hash, hashErr := receiveFileHash(c.clientContext(), clean, c.Options.HashAlgorithm, !c.Options.SendingText)
			if hashErr != nil || !bytes.Equal(hash, f.Hash) {
				summary.Updated = append(summary.Updated, clean)
			}
			continue
		}
		if !f.ModTime.IsZero() && !stat.ModTime().Equal(f.ModTime) {
			summary.Updated = append(summary.Updated, clean)
		}
	}

	for _, d := range c.EmptyFoldersToTransfer {
		clean, normErr := receivefs.Normalize(d.FolderRemote, false)
		if normErr != nil {
			continue
		}
		desiredDirs[receivefs.CollisionKey(clean)] = struct{}{}
		addAncestors(clean)
		if _, statErr := root.Lstat(clean); os.IsNotExist(statErr) {
			summary.Added = append(summary.Added, clean+"/")
		}
	}

	for _, sr := range c.syncRoots {
		desiredDirs[receivefs.CollisionKey(sr)] = struct{}{}
	}

	var walkDeleted func(dir string) error
	walkDeleted = func(dir string) error {
		entries, readErr := root.ReadDir(dir)
		if os.IsNotExist(readErr) {
			return nil
		}
		if readErr != nil {
			return readErr
		}
		for _, entry := range entries {
			name := entry.Name()
			if isCrocInternalName(name) {
				continue
			}
			rel := path.Join(dir, name)
			key := receivefs.CollisionKey(rel)
			if entry.Type()&os.ModeSymlink != 0 {
				if _, keep := desiredFiles[key]; !keep {
					summary.Deleted = append(summary.Deleted, rel)
				}
				continue
			}
			if entry.IsDir() {
				if err := walkDeleted(rel); err != nil {
					return err
				}
				if _, keepDir := desiredDirs[key]; !keepDir {
					summary.Deleted = append(summary.Deleted, rel+"/")
				}
				continue
			}
			if _, keep := desiredFiles[key]; !keep {
				summary.Deleted = append(summary.Deleted, rel)
			}
		}
		return nil
	}

	for _, syncRoot := range c.syncRoots {
		if err := walkDeleted(syncRoot); err != nil {
			return summary, err
		}
	}

	sort.Strings(summary.Added)
	sort.Strings(summary.Updated)
	sort.Strings(summary.Deleted)
	return summary, nil
}

func formatSyncSummary(s syncSummary) string {
	var b strings.Builder
	for _, item := range s.Added {
		fmt.Fprintf(&b, "  [+ Thêm mới] %s\n", item)
	}
	for _, item := range s.Updated {
		fmt.Fprintf(&b, "  [~ Cập nhật] %s\n", item)
	}
	for _, item := range s.Deleted {
		fmt.Fprintf(&b, "  [- Xóa bỏ]   %s\n", item)
	}
	fmt.Fprintf(&b, "Sync summary: %d added, %d updated, %d deleted\n", len(s.Added), len(s.Updated), len(s.Deleted))
	return b.String()
}

func (c *Client) printSyncSummary(output io.Writer) {
	if !c.Options.Sync || c.reconnecting.Load() || c.userAcceptedTransfer.Load() {
		return
	}
	summary, err := c.buildSyncSummary()
	if err != nil {
		log.Warnf("sync summary failed: %v", err)
		return
	}
	fmt.Fprint(output, "\n"+formatSyncSummary(summary))
}
