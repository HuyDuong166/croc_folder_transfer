package cli

import (
	"encoding/json"
	"os"
	"path/filepath"
	"reflect"
	"testing"
	"time"

	"github.com/schollz/croc/v11/src/croc"
)

func TestParseMenuChoice(t *testing.T) {
	for _, valid := range []struct {
		in   string
		want int
	}{
		{"1", 1},
		{" 2 ", 2},
		{"3\r\n", 3},
		{"4", 4},
	} {
		got, err := parseMenuChoice(valid.in)
		if err != nil || got != valid.want {
			t.Fatalf("parseMenuChoice(%q) = (%d, %v), want (%d, nil)", valid.in, got, err, valid.want)
		}
	}

	for _, invalid := range []string{"", "0", "5", "abc"} {
		if _, err := parseMenuChoice(invalid); err == nil {
			t.Fatalf("parseMenuChoice(%q) expected error, got nil", invalid)
		}
	}
}

func TestParseDroppedPaths(t *testing.T) {
	cases := []struct {
		in   string
		want []string
	}{
		{
			in:   `"C:\Users\Admin\My Folder\file 1.txt" "D:\test\folder 2" plain.bin`,
			want: []string{`C:\Users\Admin\My Folder\file 1.txt`, `D:\test\folder 2`, `plain.bin`},
		},
		{
			in:   `  '/tmp/with space/a.txt'   /tmp/b.txt  `,
			want: []string{`/tmp/with space/a.txt`, `/tmp/b.txt`},
		},
		{
			in:   `   `,
			want: nil,
		},
	}
	for _, tc := range cases {
		got := parseDroppedPaths(tc.in)
		if !reflect.DeepEqual(got, tc.want) {
			t.Fatalf("parseDroppedPaths(%q) = %#v, want %#v", tc.in, got, tc.want)
		}
	}
}

func TestParseReceiveInput(t *testing.T) {
	code, flags := parseReceiveInput("  1234-alpha-beta --resume --yes  ")
	if code != "1234-alpha-beta" {
		t.Fatalf("code = %q, want 1234-alpha-beta", code)
	}
	if !reflect.DeepEqual(flags, []string{"--resume", "--yes"}) {
		t.Fatalf("flags = %v, want [--resume --yes]", flags)
	}
}

func TestScanResumeSessions(t *testing.T) {
	recvDir := t.TempDir()
	senderDir := t.TempDir()

	now := time.Now().UTC().Truncate(time.Second)
	writeCP := func(dir, name string, cp croc.ResumeCheckpoint) {
		data, err := json.Marshal(cp)
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(dir, name), data, 0o600); err != nil {
			t.Fatal(err)
		}
	}

	writeCP(recvDir, ".croc-resume-r1.json", croc.ResumeCheckpoint{
		Version:      1,
		Role:         "receiver",
		SharedSecret: "recv-older",
		UpdatedAt:    now.Add(-2 * time.Minute),
	})
	writeCP(senderDir, "sender-s1.json", croc.ResumeCheckpoint{
		Version:      1,
		Role:         "sender",
		SharedSecret: "send-newer",
		Sync:         true,
		UpdatedAt:    now.Add(-1 * time.Minute),
	})
	// Invalid/empty secret file should be skipped.
	if err := os.WriteFile(filepath.Join(recvDir, ".croc-resume-bad.json"), []byte("{bad"), 0o600); err != nil {
		t.Fatal(err)
	}

	sessions := scanResumeSessions(recvDir, senderDir)
	if len(sessions) != 2 {
		t.Fatalf("len(sessions) = %d, want 2", len(sessions))
	}
	if sessions[0].SharedSecret != "send-newer" || sessions[0].Role != "sender" || !sessions[0].Sync {
		t.Fatalf("sessions[0] = %+v, want newest sender sync session", sessions[0])
	}
	if sessions[1].SharedSecret != "recv-older" || sessions[1].Role != "receiver" {
		t.Fatalf("sessions[1] = %+v, want older receiver session", sessions[1])
	}
}
