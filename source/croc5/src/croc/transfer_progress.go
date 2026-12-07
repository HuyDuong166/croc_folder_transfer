package croc

import (
	"fmt"
	"io"
	"os"
	"sync"
	"time"

	"github.com/schollz/croc/v11/src/termui"
	"github.com/schollz/progressbar/v3"
)

// A negotiated bundle session shares one visible bar across bundles and the
// individual files between them. Per-file bars still drive completion callbacks.
type transferProgressDisplay struct {
	mu              sync.Mutex
	bar             *progressbar.ProgressBar
	output          io.Writer
	colorEnabled    bool
	totalFiles      int
	fileNumber      int
	filename        string
	unitFileIndex   int
	unitSize        int64
	unitDone        int64
	credited        map[int]bool
	creditedOffsets map[int]int64
	seeded          bool
	started         bool
	closed          bool
}

func newTransferProgressDisplay(files []FileInfo, folders int, output io.Writer, colorEnabled bool) *transferProgressDisplay {
	total := int64(folders)
	for _, file := range files {
		// Empty files use the same one-byte indicator as individual transfers.
		total += max(int64(1), file.Size)
	}
	p := &transferProgressDisplay{output: output, colorEnabled: colorEnabled, totalFiles: len(files) + folders, unitFileIndex: -1}
	p.bar = termui.NewProgress(termui.ProgressConfig{
		Max:                  max(int64(1), total),
		Writer:               output,
		ColorEnabled:         colorEnabled,
		SkipRenderBlankState: true,
		Throttle:             100 * time.Millisecond,
	})
	return p
}

func (c *Client) progressDisplaySnapshot() *transferProgressDisplay {
	c.barMu.RLock()
	defer c.barMu.RUnlock()
	return c.progressDisplay
}

func (c *Client) ensureProgressDisplay(bundle bool) *transferProgressDisplay {
	if !bundle && !(c.bundles.peerHandshake && (c.Options.IsSender || c.bundles.manifest) && c.bundleTransferEligible() && len(c.FilesToTransfer) > 1) {
		return nil
	}
	c.barMu.Lock()
	defer c.barMu.Unlock()
	if c.progressDisplay == nil {
		output, colorEnabled := termui.Output(os.Stderr)
		c.progressDisplay = newTransferProgressDisplay(c.FilesToTransfer, len(c.EmptyFoldersToTransfer), output, colorEnabled)
		if c.reconnecting.Load() && !c.Options.IsSender {
			c.progressDisplay.creditCompletedFiles(c.FilesToTransfer, c.FilesHasFinished)
		}
	}
	return c.progressDisplay
}

// creditCompletedFiles pre-seeds the total progress bar with files already
// completed on disk before/during a reconnect, guarding against double-counting.
func (p *transferProgressDisplay) creditCompletedFiles(files []FileInfo, completed map[int]struct{}) {
	if len(completed) == 0 {
		return
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.closed {
		return
	}
	if p.credited == nil {
		p.credited = make(map[int]bool, len(completed))
	}
	var delta int64
	for idx := range completed {
		if idx < 0 || idx >= len(files) || p.credited[idx] {
			continue
		}
		p.credited[idx] = true
		delta += max(int64(1), files[idx].Size)
	}
	if delta > 0 {
		_ = p.bar.Add64(delta)
	}
}

// creditCompletedUpTo pre-seeds the total progress bar on the sender side for
// files [0, limit) that the receiver skipped on reconnect.
// Once normal transfer has started or seeding has already run for this display,
// subsequent calls are ignored to prevent double-counting across files.
func (p *transferProgressDisplay) creditCompletedUpTo(files []FileInfo, limit int) {
	if limit <= 0 {
		return
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.closed || p.started || p.seeded {
		return
	}
	p.seeded = true
	if p.credited == nil {
		p.credited = make(map[int]bool, limit)
	}
	var delta int64
	for idx := 0; idx < limit && idx < len(files); idx++ {
		if p.credited[idx] {
			continue
		}
		p.credited[idx] = true
		delta += max(int64(1), files[idx].Size)
	}
	if delta > 0 {
		_ = p.bar.Add64(delta)
	}
}

// creditCurrentFileOffset pre-seeds the total progress bar with the already-transferred
// byte offset of the current resuming file, guarding against double-counting.
func (p *transferProgressDisplay) creditCurrentFileOffset(fileIndex int, bytesDone int64) {
	if fileIndex < 0 || bytesDone <= 0 {
		return
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.closed {
		return
	}
	if p.creditedOffsets == nil {
		p.creditedOffsets = make(map[int]int64)
	}
	already := p.creditedOffsets[fileIndex]
	if bytesDone <= already {
		return
	}
	delta := bytesDone - already
	p.creditedOffsets[fileIndex] = bytesDone
	if p.unitFileIndex == fileIndex {
		if p.unitSize > 0 {
			p.unitDone = max(p.unitDone, min(p.unitSize, bytesDone))
		} else {
			p.unitDone = max(p.unitDone, bytesDone)
		}
	}
	_ = p.bar.Add64(delta)
}

func (p *transferProgressDisplay) markCredited(indices ...int) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.credited == nil {
		p.credited = make(map[int]bool, len(indices))
	}
	for _, idx := range indices {
		p.credited[idx] = true
	}
}

func (p *transferProgressDisplay) describe(filename string, number int) {
	if filename == "" {
		filename = p.filename
	}
	number = min(p.totalFiles, max(p.fileNumber, number))
	if filename == p.filename && number == p.fileNumber {
		return
	}
	p.filename, p.fileNumber = filename, number
	p.bar.Describe(termui.ProgressDescription(fmt.Sprintf("%d/%d ", p.fileNumber, p.totalFiles), p.filename, p.colorEnabled))
}

func (p *transferProgressDisplay) begin(size int64, filename string, number int) {
	p.beginFile(-1, size, filename, number)
}

func (p *transferProgressDisplay) beginFile(fileIndex int, size int64, filename string, number int) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.started = true
	p.unitFileIndex = fileIndex
	p.unitSize = size
	p.unitDone = 0
	if fileIndex >= 0 && p.creditedOffsets != nil {
		p.unitDone = min(size, p.creditedOffsets[fileIndex])
	}
	p.describe(filename, number)
}

func (p *transferProgressDisplay) advance(filename string, number int, delta int64) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.closed {
		return
	}
	p.started = true
	if filename != "" && (filename != p.filename || number > p.fileNumber) {
		p.describe(filename, number)
	}
	delta = min(max(int64(0), delta), p.unitSize-p.unitDone)
	p.unitDone += delta
	_ = p.bar.Add64(delta)
}

func (p *transferProgressDisplay) finishUnit() {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.started = true
	_ = p.bar.Add64(p.unitSize - p.unitDone)
	p.unitDone = p.unitSize
}

func (p *transferProgressDisplay) completeFile(number int) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.describe("", number)
}

func (p *transferProgressDisplay) close(success bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.closed {
		return
	}
	p.closed = true
	if success {
		p.describe("", p.totalFiles)
		_ = p.bar.Finish()
	}
	_, _ = fmt.Fprintln(p.output)
}
