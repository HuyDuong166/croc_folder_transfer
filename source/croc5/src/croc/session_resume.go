package croc

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"

	log "github.com/schollz/croc/v11/src/logger"
	"github.com/schollz/croc/v11/src/models"
	"github.com/schollz/croc/v11/src/receivefs"
)

const (
	resumeCheckpointVersion = 1
	resumeFlushChunkStep    = 16 // Flush checkpoint every 16 chunks (~512KB with 32KB chunks)
)

// ResumeCheckpoint persists the transfer session state so an interrupted
// transfer can be resumed across process or machine restarts via --resume.
type ResumeCheckpoint struct {
	Version       int               `json:"version"`
	SessionID     string            `json:"session_id"`
	Role          string            `json:"role"` // "sender" or "receiver"
	SharedSecret  string            `json:"shared_secret"`
	RelayAddress  string            `json:"relay_address"`
	RelayAddress6 string            `json:"relay_address6"`
	RelayPassword string            `json:"relay_password"`
	PublicRelay   bool              `json:"public_relay"`
	RoomName      string            `json:"room_name"`
	Sync          bool              `json:"sync"`
	SyncRoots     []string          `json:"sync_roots,omitempty"`
	HashAlgorithm string            `json:"hash_algorithm"`
	NoCompress    bool              `json:"no_compress"`
	NoBundle      bool              `json:"no_bundle"`
	ChunkSize     int64             `json:"chunk_size"`
	Files         []ResumeFileState `json:"files"`
	EmptyFolders  []FileInfo        `json:"empty_folders,omitempty"`
	UpdatedAt     time.Time         `json:"updated_at"`
}

// ResumeFileState tracks per-file progress, chunk bitmap, and per-chunk SHA-256
// hashes for integrity verification and corrupted-chunk rollback.
type ResumeFileState struct {
	Index          int         `json:"index"`
	FolderSource   string      `json:"folder_source,omitempty"`
	FolderRemote   string      `json:"folder_remote"`
	Name           string      `json:"name"`
	Size           int64       `json:"size"`
	Mode           os.FileMode `json:"mode"`
	ModTime        time.Time   `json:"mod_time"`
	Symlink        string      `json:"symlink,omitempty"`
	FileHash       []byte      `json:"file_hash,omitempty"`
	Completed      bool        `json:"completed"`
	VerifiedOffset int64       `json:"verified_offset"`
	ChunkHashes    [][]byte    `json:"chunk_hashes,omitempty"`
	WrittenChunks  []bool      `json:"written_chunks,omitempty"`
}

func resumeSessionID(role, sharedSecret string) string {
	sum := sha256.Sum256([]byte(role + ":" + sharedSecret))
	return hex.EncodeToString(sum[:8])
}

func receiverCheckpointFilename(sessionID string) string {
	return fmt.Sprintf(".croc-resume-%s.json", sessionID)
}

// DefaultSenderResumeDir returns the directory used to store sender-side
// resume checkpoints.
func DefaultSenderResumeDir() (string, error) {
	cfg, err := os.UserConfigDir()
	if err != nil {
		return "", fmt.Errorf("resolve user config dir: %w", err)
	}
	return filepath.Join(cfg, "croc", "resume"), nil
}

func (c *Client) senderResumeDir() (string, error) {
	if c.Options.ResumeDir != "" {
		return c.Options.ResumeDir, nil
	}
	return DefaultSenderResumeDir()
}

func senderCheckpointPath(dir, sessionID string) string {
	return filepath.Join(dir, fmt.Sprintf("sender-%s.json", sessionID))
}

// SaveSenderCheckpoint atomically writes a sender checkpoint to dir.
func SaveSenderCheckpoint(dir string, cp *ResumeCheckpoint) error {
	if dir == "" || cp == nil {
		return nil
	}
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return err
	}
	cp.Version = resumeCheckpointVersion
	cp.UpdatedAt = time.Now().UTC()
	data, err := json.MarshalIndent(cp, "", "  ")
	if err != nil {
		return err
	}
	target := senderCheckpointPath(dir, cp.SessionID)
	tmp, err := os.CreateTemp(dir, ".croc-resume-*.tmp")
	if err != nil {
		return err
	}
	tmpName := tmp.Name()
	cleanup := true
	defer func() {
		if cleanup {
			_ = os.Remove(tmpName)
		}
	}()
	if _, err = tmp.Write(data); err != nil {
		_ = tmp.Close()
		return err
	}
	if err = tmp.Chmod(0o600); err != nil {
		_ = tmp.Close()
		return err
	}
	if err = tmp.Sync(); err != nil {
		_ = tmp.Close()
		return err
	}
	if err = tmp.Close(); err != nil {
		return err
	}
	if err = os.Rename(tmpName, target); err != nil {
		return err
	}
	cleanup = false
	return nil
}

// LoadSenderCheckpoint loads a sender checkpoint matching sharedSecret, or the
// most recently updated sender checkpoint if sharedSecret is empty.
func LoadSenderCheckpoint(dir, sharedSecret string) (*ResumeCheckpoint, error) {
	if dir == "" {
		var err error
		dir, err = DefaultSenderResumeDir()
		if err != nil {
			return nil, err
		}
	}
	if sharedSecret != "" {
		sid := resumeSessionID("sender", sharedSecret)
		data, err := os.ReadFile(senderCheckpointPath(dir, sid))
		if err != nil {
			return nil, fmt.Errorf("load sender checkpoint: %w", err)
		}
		var cp ResumeCheckpoint
		if err := json.Unmarshal(data, &cp); err != nil {
			return nil, fmt.Errorf("parse sender checkpoint: %w", err)
		}
		return &cp, nil
	}
	entries, err := os.ReadDir(dir)
	if err != nil {
		return nil, fmt.Errorf("read sender resume dir: %w", err)
	}
	var candidates []*ResumeCheckpoint
	for _, entry := range entries {
		if entry.IsDir() || !strings.HasPrefix(entry.Name(), "sender-") || !strings.HasSuffix(entry.Name(), ".json") {
			continue
		}
		data, readErr := os.ReadFile(filepath.Join(dir, entry.Name()))
		if readErr != nil {
			continue
		}
		var cp ResumeCheckpoint
		if json.Unmarshal(data, &cp) == nil && cp.Role == "sender" && cp.SharedSecret != "" {
			candidates = append(candidates, &cp)
		}
	}
	if len(candidates) == 0 {
		return nil, os.ErrNotExist
	}
	sort.Slice(candidates, func(i, j int) bool {
		return candidates[i].UpdatedAt.After(candidates[j].UpdatedAt)
	})
	return candidates[0], nil
}

// DeleteSenderCheckpoint removes the sender checkpoint file for sessionID.
func DeleteSenderCheckpoint(dir, sessionID string) error {
	if dir == "" || sessionID == "" {
		return nil
	}
	err := os.Remove(senderCheckpointPath(dir, sessionID))
	if os.IsNotExist(err) {
		return nil
	}
	return err
}

// SaveReceiverCheckpoint atomically writes a receiver checkpoint inside root.
func SaveReceiverCheckpoint(root *receivefs.Root, cp *ResumeCheckpoint) error {
	if root == nil || cp == nil {
		return nil
	}
	cp.Version = resumeCheckpointVersion
	cp.UpdatedAt = time.Now().UTC()
	data, err := json.MarshalIndent(cp, "", "  ")
	if err != nil {
		return err
	}
	return root.WriteFileAtomic(receiverCheckpointFilename(cp.SessionID), data, 0o600)
}

// LoadReceiverCheckpoint loads a receiver checkpoint matching sharedSecret from
// root, or the most recently updated receiver checkpoint if sharedSecret is empty.
func LoadReceiverCheckpoint(root *receivefs.Root, sharedSecret string) (*ResumeCheckpoint, error) {
	if root == nil {
		return nil, errors.New("missing receive root")
	}
	if sharedSecret != "" {
		sid := resumeSessionID("receiver", sharedSecret)
		data, err := root.ReadFile(receiverCheckpointFilename(sid))
		if err != nil {
			return nil, fmt.Errorf("load receiver checkpoint: %w", err)
		}
		var cp ResumeCheckpoint
		if err := json.Unmarshal(data, &cp); err != nil {
			return nil, fmt.Errorf("parse receiver checkpoint: %w", err)
		}
		return &cp, nil
	}
	names, err := root.ListResumeCheckpoints()
	if err != nil {
		return nil, err
	}
	var candidates []*ResumeCheckpoint
	for _, name := range names {
		data, readErr := root.ReadFile(name)
		if readErr != nil {
			continue
		}
		var cp ResumeCheckpoint
		if json.Unmarshal(data, &cp) == nil && cp.Role == "receiver" && cp.SharedSecret != "" {
			candidates = append(candidates, &cp)
		}
	}
	if len(candidates) == 0 {
		return nil, os.ErrNotExist
	}
	sort.Slice(candidates, func(i, j int) bool {
		return candidates[i].UpdatedAt.After(candidates[j].UpdatedAt)
	})
	return candidates[0], nil
}

// DeleteReceiverCheckpoint removes the receiver checkpoint file from root.
func DeleteReceiverCheckpoint(root *receivefs.Root, sessionID string) error {
	if root == nil || sessionID == "" {
		return nil
	}
	err := root.Remove(receiverCheckpointFilename(sessionID))
	if os.IsNotExist(err) {
		return nil
	}
	return err
}

func (c *Client) initResumeCheckpoint(role string) {
	c.resumeMu.Lock()
	defer c.resumeMu.Unlock()

	chunkSize := int64(models.TCP_BUFFER_SIZE / 2)
	if c.resumeCheckpoint != nil && c.resumeCheckpoint.Role == role && c.resumeCheckpoint.SharedSecret == c.Options.SharedSecret {
		// Merge/refresh metadata if files were newly populated
		if len(c.resumeCheckpoint.Files) == 0 && len(c.FilesToTransfer) > 0 {
			c.resumeCheckpoint.Files = buildResumeFileStates(c.FilesToTransfer, chunkSize)
		}
		c.resumeCheckpoint.EmptyFolders = append([]FileInfo(nil), c.EmptyFoldersToTransfer...)
		c.resumeCheckpoint.Sync = c.Options.Sync
		c.resumeCheckpoint.SyncRoots = append([]string(nil), c.syncRoots...)
		c.resumeCheckpoint.HashAlgorithm = c.Options.HashAlgorithm
		c.resumeCheckpoint.NoCompress = c.Options.NoCompress
		c.resumeCheckpoint.NoBundle = c.Options.NoBundle
		return
	}

	relayAddr := c.getActiveRelayAddress()
	if relayAddr == "" {
		relayAddr = c.initialRelayAddress
	}
	if relayAddr == "" {
		relayAddr = c.Options.RelayAddress
	}
	relayAddr6 := c.initialRelayAddress6
	if relayAddr6 == "" {
		relayAddr6 = c.Options.RelayAddress6
	}

	c.resumeCheckpoint = &ResumeCheckpoint{
		Version:       resumeCheckpointVersion,
		SessionID:     resumeSessionID(role, c.Options.SharedSecret),
		Role:          role,
		SharedSecret:  c.Options.SharedSecret,
		RelayAddress:  relayAddr,
		RelayAddress6: relayAddr6,
		RelayPassword: c.Options.RelayPassword,
		PublicRelay:   c.Options.PublicRelay,
		RoomName:      c.baseRoomName,
		Sync:          c.Options.Sync,
		SyncRoots:     append([]string(nil), c.syncRoots...),
		HashAlgorithm: c.Options.HashAlgorithm,
		NoCompress:    c.Options.NoCompress,
		NoBundle:      c.Options.NoBundle,
		ChunkSize:     chunkSize,
		Files:         buildResumeFileStates(c.FilesToTransfer, chunkSize),
		EmptyFolders:  append([]FileInfo(nil), c.EmptyFoldersToTransfer...),
	}
}

func buildResumeFileStates(files []FileInfo, chunkSize int64) []ResumeFileState {
	states := make([]ResumeFileState, len(files))
	for i, f := range files {
		numChunks := 0
		if f.Size > 0 && chunkSize > 0 {
			numChunks = int((f.Size + chunkSize - 1) / chunkSize)
		}
		states[i] = ResumeFileState{
			Index:         i,
			FolderSource:  f.FolderSource,
			FolderRemote:  f.FolderRemote,
			Name:          f.Name,
			Size:          f.Size,
			Mode:          f.Mode,
			ModTime:       f.ModTime,
			Symlink:       f.Symlink,
			FileHash:      append([]byte(nil), f.Hash...),
			WrittenChunks: make([]bool, numChunks),
			ChunkHashes:   make([][]byte, numChunks),
		}
	}
	return states
}

func (c *Client) saveResumeCheckpointLocked() {
	cp := c.resumeCheckpoint
	if cp == nil || c.Options.SendingText || c.Options.Stdout {
		return
	}
	if c.Options.IsSender {
		dir, err := c.senderResumeDir()
		if err != nil {
			log.Debugf("sender resume dir: %v", err)
			return
		}
		if err := SaveSenderCheckpoint(dir, cp); err != nil {
			log.Debugf("save sender checkpoint: %v", err)
		}
		return
	}
	root, err := c.receiveFilesystem()
	if err != nil {
		log.Debugf("receiver resume root: %v", err)
		return
	}
	if err := SaveReceiverCheckpoint(root, cp); err != nil {
		log.Debugf("save receiver checkpoint: %v", err)
	}
}

func (c *Client) saveResumeCheckpoint() {
	c.resumeMu.Lock()
	defer c.resumeMu.Unlock()
	c.saveResumeCheckpointLocked()
}

func (c *Client) cleanupResumeCheckpoint() {
	c.resumeMu.Lock()
	cp := c.resumeCheckpoint
	c.resumeMu.Unlock()
	if cp == nil {
		return
	}
	if c.Options.IsSender {
		dir, err := c.senderResumeDir()
		if err == nil {
			if delErr := DeleteSenderCheckpoint(dir, cp.SessionID); delErr != nil {
				log.Debugf("delete sender checkpoint: %v", delErr)
			}
		}
		return
	}
	root, err := c.receiveFilesystem()
	if err == nil {
		if delErr := DeleteReceiverCheckpoint(root, cp.SessionID); delErr != nil {
			log.Debugf("delete receiver checkpoint: %v", delErr)
		}
	}
}

func (c *Client) recordResumeChunk(fileIndex int, offset int64, data []byte) {
	c.resumeMu.Lock()
	defer c.resumeMu.Unlock()

	cp := c.resumeCheckpoint
	if cp == nil || fileIndex < 0 || fileIndex >= len(cp.Files) || cp.ChunkSize <= 0 {
		return
	}
	fs := &cp.Files[fileIndex]
	if fs.Size <= 0 {
		return
	}
	chunkIdx := int(offset / cp.ChunkSize)
	numChunks := int((fs.Size + cp.ChunkSize - 1) / cp.ChunkSize)
	if chunkIdx < 0 || chunkIdx >= numChunks {
		return
	}
	if len(fs.WrittenChunks) != numChunks {
		grown := make([]bool, numChunks)
		copy(grown, fs.WrittenChunks)
		fs.WrittenChunks = grown
	}
	if len(fs.ChunkHashes) != numChunks {
		grown := make([][]byte, numChunks)
		copy(grown, fs.ChunkHashes)
		fs.ChunkHashes = grown
	}
	sum := sha256.Sum256(data)
	fs.WrittenChunks[chunkIdx] = true
	fs.ChunkHashes[chunkIdx] = sum[:]

	// Advance contiguous verified offset
	verified := int64(0)
	for i := 0; i < numChunks; i++ {
		if !fs.WrittenChunks[i] {
			break
		}
		end := min(int64(i+1)*cp.ChunkSize, fs.Size)
		verified = end
	}
	fs.VerifiedOffset = verified

	c.resumeChunksSinceFlush++
	if c.resumeChunksSinceFlush >= resumeFlushChunkStep {
		c.resumeChunksSinceFlush = 0
		c.saveResumeCheckpointLocked()
	}
}

func (c *Client) markResumeFileCompleted(fileIndex int) {
	c.resumeMu.Lock()
	defer c.resumeMu.Unlock()

	cp := c.resumeCheckpoint
	if cp == nil || fileIndex < 0 || fileIndex >= len(cp.Files) {
		return
	}
	cp.Files[fileIndex].Completed = true
	cp.Files[fileIndex].VerifiedOffset = cp.Files[fileIndex].Size
	c.resumeChunksSinceFlush = 0
	c.saveResumeCheckpointLocked()
}

func (c *Client) isResumeFileCompleted(fileIndex int) bool {
	c.resumeMu.Lock()
	defer c.resumeMu.Unlock()

	cp := c.resumeCheckpoint
	if cp == nil || fileIndex < 0 || fileIndex >= len(cp.Files) {
		return false
	}
	return cp.Files[fileIndex].Completed
}

// reconcileResumeChunks verifies chunks previously recorded in the checkpoint
// against the data on disk. Any chunk whose SHA-256 does not match is rolled
// back so it will be re-requested from the sender.
func (c *Client) reconcileResumeChunks(fileIndex int, file *os.File, fileSize int64) (missingRanges []int64, verifiedBytes int64, verifiedChunks int, hasCheckpointData bool, err error) {
	c.resumeMu.Lock()
	defer c.resumeMu.Unlock()

	cp := c.resumeCheckpoint
	if cp == nil || fileIndex < 0 || fileIndex >= len(cp.Files) || cp.ChunkSize <= 0 || fileSize <= 0 {
		return nil, 0, 0, false, nil
	}
	fs := &cp.Files[fileIndex]
	if fs.Size != fileSize {
		return nil, 0, 0, false, nil
	}
	chunkSize := cp.ChunkSize
	numChunks := int((fileSize + chunkSize - 1) / chunkSize)
	if len(fs.WrittenChunks) != numChunks || len(fs.ChunkHashes) != numChunks {
		return nil, 0, 0, false, nil
	}

	// Check if any chunk was previously written
	anyWritten := false
	for _, w := range fs.WrittenChunks {
		if w {
			anyWritten = true
			break
		}
	}
	if !anyWritten {
		return nil, 0, 0, false, nil
	}

	buf := make([]byte, chunkSize)
	var runStart, runCount int64
	flushRun := func() {
		if runCount == 0 {
			return
		}
		if len(missingRanges) == 0 {
			missingRanges = append(missingRanges, chunkSize)
		}
		missingRanges = append(missingRanges, runStart, runCount)
		runCount = 0
	}

	for idx := 0; idx < numChunks; idx++ {
		offset := int64(idx) * chunkSize
		expectedLen := min(chunkSize, fileSize-offset)
		valid := false
		if fs.WrittenChunks[idx] && len(fs.ChunkHashes[idx]) == sha256.Size {
			n, readErr := file.ReadAt(buf[:expectedLen], offset)
			if (readErr == nil || readErr == io.EOF) && int64(n) == expectedLen {
				sum := sha256.Sum256(buf[:expectedLen])
				if bytes.Equal(sum[:], fs.ChunkHashes[idx]) {
					valid = true
				}
			}
			if !valid {
				log.Warnf("resume: chunk %d at offset %d failed SHA-256 check, rolling back", idx, offset)
				fs.WrittenChunks[idx] = false
				fs.ChunkHashes[idx] = nil
			}
		}
		if valid {
			flushRun()
			verifiedBytes += expectedLen
			verifiedChunks++
		} else {
			if runCount == 0 {
				runStart = offset
			}
			runCount++
		}
	}
	flushRun()

	if verifiedChunks == 0 {
		// Nothing valid on disk, request all chunks
		return nil, 0, 0, true, nil
	}
	if len(missingRanges) == 0 {
		// All chunks verified; represent 0 missing chunks as [chunkSize]
		missingRanges = []int64{chunkSize}
	}
	c.saveResumeCheckpointLocked()
	return missingRanges, verifiedBytes, verifiedChunks, true, nil
}
