package croc

import (
	"bytes"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestReceiveUpdateInterruptionKeepsWholeOldFileSet(t *testing.T) {
	for _, interrupted := range []string{"sender", "receiver"} {
		t.Run(interrupted, func(t *testing.T) {
			source, destination := t.TempDir(), t.TempDir()
			t.Chdir(destination)
			t.Setenv("XDG_CONFIG_HOME", t.TempDir())
			if err := os.Mkdir("project", 0o755); err != nil {
				t.Fatal(err)
			}
			var files []FileInfo
			for i, name := range []string{"a.bin", "b.bin"} {
				size := 64 * 1024
				if i == 1 {
					size = 2 * 1024 * 1024
				}
				if err := os.WriteFile(filepath.Join(source, name), bytes.Repeat([]byte{byte(42 + i)}, size), 0o640); err != nil {
					t.Fatal(err)
				}
				if err := os.WriteFile(filepath.Join("project", name), []byte("old-"+name), 0o640); err != nil {
					t.Fatal(err)
				}
				stat, err := os.Stat(filepath.Join(source, name))
				if err != nil {
					t.Fatal(err)
				}
				files = append(files, FileInfo{Name: name, FolderSource: source, FolderRemote: "project", Size: int64(size), Mode: stat.Mode(), ModTime: stat.ModTime()})
			}
			port, stop := startReconnectRelay(t)
			defer stop()
			options := Options{SharedSecret: fmt.Sprintf("update-%s-%d", interrupted, time.Now().UnixNano()), RelayAddress: "127.0.0.1:" + port, RelayPassword: "pass123", DisableLocal: true, DisableClipboard: true, NoPrompt: true, Overwrite: true, NoCompress: true, NoBundle: true, HashAlgorithm: "xxhash", Curve: "p256", Transport: TransportAuto, ResumeDir: t.TempDir()}
			sendOptions := options
			sendOptions.IsSender, sendOptions.ThrottleUpload = true, "512k"
			sendOptions.Transport = TransportRelay
			sender, err := newTestClient(sendOptions)
			if err != nil {
				t.Fatal(err)
			}
			receiver, err := newTestClient(options)
			if err != nil {
				t.Fatal(err)
			}
			defer sender.stop.Cancel()
			defer receiver.stop.Cancel()
			results := make(chan error, 2)
			go func() { results <- sender.Send(files, nil, 1) }()
			go func() { results <- receiver.Receive() }()
			deadline := time.Now().Add(15 * time.Second)
			reached := false
			secondStage := filepath.Join(destination, ".croc-update-"+resumeSessionID("update", options.SharedSecret), "new", updatePathKey("project/b.bin"))
			for time.Now().Before(deadline) {
				if f, err := os.Open(secondStage); err == nil {
					var marker [1]byte
					n, _ := f.ReadAt(marker[:], 128*1024)
					_ = f.Close()
					reached = n == 1 && marker[0] == 43
				}
				if reached {
					break
				}
				time.Sleep(10 * time.Millisecond)
			}
			if !reached {
				t.Fatal("transfer did not reach second file")
			}
			if interrupted == "sender" {
				sender.stop.Cancel()
			} else {
				receiver.stop.Cancel()
			}
			time.Sleep(50 * time.Millisecond)
			for _, name := range []string{"a.bin", "b.bin"} {
				got, err := os.ReadFile(filepath.Join("project", name))
				if err != nil || string(got) != "old-"+name {
					t.Fatalf("single-peer interruption changed %s: %q (%v)", name, got, err)
				}
			}
			// The other peer may enter reconnect; stopping it does not publish stages.
			sender.stop.Cancel()
			receiver.stop.Cancel()
			for range 2 {
				select {
				case <-results:
				case <-time.After(10 * time.Second):
					t.Fatal("interrupted transfer did not stop")
				}
			}
			for _, name := range []string{"a.bin", "b.bin"} {
				got, err := os.ReadFile(filepath.Join("project", name))
				if err != nil || string(got) != "old-"+name {
					t.Fatalf("%s old version lost: %q (%v)", name, got, err)
				}
			}
			if receiver.receiveUpdate == nil || len(receiver.receiveUpdate.Entries) != 2 {
				t.Fatal("staged files not retained for resume")
			}
		})
	}
}
