package cli

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/schollz/croc/v11/src/croc"
	"github.com/schollz/croc/v11/src/utils"
)

type resumeSessionEntry struct {
	Path         string
	Role         string
	SharedSecret string
	FileCount    int
	Sync         bool
	UpdatedAt    time.Time
}

func parseMenuChoice(input string) (int, error) {
	trimmed := strings.TrimSpace(input)
	choice, err := strconv.Atoi(trimmed)
	if err != nil || choice < 1 || choice > 4 {
		return 0, fmt.Errorf("invalid menu choice %q: please enter 1, 2, 3, or 4", trimmed)
	}
	return choice, nil
}

// parseDroppedPaths splits a line of space-separated or quoted drag-and-drop
// file/folder paths and strips surrounding single or double quotes.
func parseDroppedPaths(input string) []string {
	var paths []string
	var cur strings.Builder
	var quote rune

	flush := func() {
		if cur.Len() > 0 {
			paths = append(paths, cur.String())
			cur.Reset()
		}
	}

	for _, r := range strings.TrimSpace(input) {
		switch {
		case quote != 0:
			if r == quote {
				quote = 0
			} else {
				cur.WriteRune(r)
			}
		case r == '"' || r == '\'':
			quote = r
		case r == ' ' || r == '\t' || r == '\r' || r == '\n':
			flush()
		default:
			cur.WriteRune(r)
		}
	}
	flush()
	return paths
}

func parseReceiveInput(input string) (code string, extraFlags []string) {
	fields := strings.Fields(strings.TrimSpace(input))
	for _, f := range fields {
		if strings.HasPrefix(f, "-") {
			extraFlags = append(extraFlags, f)
		} else if code == "" {
			code = f
		}
	}
	return code, extraFlags
}

func scanResumeSessions(recvDir, senderDir string) []resumeSessionEntry {
	var entries []resumeSessionEntry
	seen := make(map[string]struct{})

	scanDir := func(dir, pattern string) {
		if dir == "" {
			return
		}
		matches, err := filepath.Glob(filepath.Join(dir, pattern))
		if err != nil {
			return
		}
		for _, p := range matches {
			data, err := os.ReadFile(p)
			if err != nil {
				continue
			}
			var cp croc.ResumeCheckpoint
			if err := json.Unmarshal(data, &cp); err != nil {
				continue
			}
			if cp.SharedSecret == "" || cp.Role == "" {
				continue
			}
			key := cp.Role + ":" + cp.SharedSecret
			if _, ok := seen[key]; ok {
				continue
			}
			seen[key] = struct{}{}
			entries = append(entries, resumeSessionEntry{
				Path:         p,
				Role:         cp.Role,
				SharedSecret: cp.SharedSecret,
				FileCount:    len(cp.Files),
				Sync:         cp.Sync,
				UpdatedAt:    cp.UpdatedAt,
			})
		}
	}

	scanDir(recvDir, ".croc-resume-*.json")
	scanDir(senderDir, "sender-*.json")
	if senderDir != recvDir {
		scanDir(senderDir, ".croc-resume-*.json")
	}

	sort.Slice(entries, func(i, j int) bool {
		return entries[i].UpdatedAt.After(entries[j].UpdatedAt)
	})
	return entries
}

func hasFlag(flags []string, target string) bool {
	for _, f := range flags {
		if f == target {
			return true
		}
	}
	return false
}

func runInteractiveMenu(ctx context.Context) error {
	wd, err := os.Getwd()
	if err != nil {
		wd = "."
	}
	fmt.Println("=== croc5 Interactive Mode ===")
	fmt.Printf("Working directory: %s\n", wd)
	fmt.Println("1. Receive files (Nhan file / thu muc)")
	fmt.Println("2. Send files / folders (Gui file / thu muc)")
	fmt.Println("3. Sync folder (Dong bo thu muc --sync)")
	fmt.Println("4. Resume previous transfer (Tiep tuc phien bi gian doan --resume)")

	choiceInput, err := utils.GetInputContext(ctx, "Select mode (1-4): ")
	if err != nil {
		return err
	}
	choice, err := parseMenuChoice(choiceInput)
	if err != nil {
		return err
	}

	var args []string
	switch choice {
	case 1:
		raw, err := utils.GetInputContext(ctx, "Enter receive code (optional flags e.g. --resume --yes): ")
		if err != nil {
			return err
		}
		code, flags := parseReceiveInput(raw)
		if code == "" && !hasFlag(flags, "--resume") {
			return fmt.Errorf("receive code cannot be empty")
		}
		if code != "" && !hasFlag(flags, "--resume") {
			for _, s := range scanResumeSessions(".", "") {
				if s.Role == "receiver" && s.SharedSecret == code {
					flags = append(flags, "--resume")
					break
				}
			}
		}
		args = append([]string{os.Args[0]}, flags...)
		if code != "" {
			args = append(args, code)
		}

	case 2, 3:
		prompt := "Enter or drag-and-drop file/folder path(s): "
		if choice == 3 {
			prompt = "Enter or drag-and-drop folder path to sync: "
		}
		rawPaths, err := utils.GetInputContext(ctx, prompt)
		if err != nil {
			return err
		}
		paths := parseDroppedPaths(rawPaths)
		if len(paths) == 0 {
			return fmt.Errorf("no file or folder path provided")
		}
		code, err := utils.GetInputContext(ctx, "Enter custom code (leave empty to auto-generate): ")
		if err != nil {
			return err
		}
		code = strings.TrimSpace(code)

		args = []string{os.Args[0], "send"}
		if choice == 3 {
			args = append(args, "--sync")
		}
		if code != "" {
			args = append(args, "--code", code)
		}
		args = append(args, paths...)

	case 4:
		senderDir, _ := croc.DefaultSenderResumeDir()
		sessions := scanResumeSessions(".", senderDir)
		if len(sessions) == 0 {
			return fmt.Errorf("no saved resume sessions found")
		}
		fmt.Println("\nAvailable resume sessions:")
		for i, s := range sessions {
			syncTag := ""
			if s.Sync {
				syncTag = " [sync]"
			}
			fmt.Printf("  %d. [%s%s] code=%s files=%d updated=%s\n",
				i+1, s.Role, syncTag, s.SharedSecret, s.FileCount, s.UpdatedAt.Local().Format("2006-01-02 15:04:05"))
		}
		selInput, err := utils.GetInputContext(ctx, "Select session number (Enter for 1): ")
		if err != nil {
			return err
		}
		idx := 1
		if trimmed := strings.TrimSpace(selInput); trimmed != "" {
			parsed, convErr := strconv.Atoi(trimmed)
			if convErr != nil || parsed < 1 || parsed > len(sessions) {
				return fmt.Errorf("invalid session selection %q", trimmed)
			}
			idx = parsed
		}
		selected := sessions[idx-1]
		if selected.Role == "sender" {
			args = []string{os.Args[0], "send", "--resume", "--code", selected.SharedSecret}
		} else {
			args = []string{os.Args[0], "--resume", selected.SharedSecret}
		}
	}

	return newApp().RunContext(ctx, args)
}
